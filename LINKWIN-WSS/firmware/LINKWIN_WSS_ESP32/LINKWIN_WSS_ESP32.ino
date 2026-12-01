#define USE_TLS 1
#define TLS_VERIFY 0
#define LIB_DEBUG 1
#include <Arduino.h>
#include <WiFi.h>
#if USE_TLS
#include <WiFiClientSecure.h>
#endif
#if LIB_DEBUG
#define DEBUG_ESP_PORT Serial
#endif
#include <WebSocketsClient.h>
#include <time.h>
#include "root_ca.h"
#include "secrets.h"

static const char* WIFI_SSID = "LINKWIN-LAB";
static const char* WIFI_PASSWORD = "12345678";
static const char* WS_HOST = "linkwin-wss-1.onrender.com";
static const uint16_t WS_PORT = USE_TLS ? 443 : 10000;
static const char* WS_PATH = "/ws";
static const char* DEVICE_ID = "radio-b";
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
char authHeader[96];
SemaphoreHandle_t logMutex;
SemaphoreHandle_t wsMutex;
TaskHandle_t networkTaskHandle, captureTaskHandle, playbackTaskHandle;
portMUX_TYPE playbackMux = portMUX_INITIALIZER_UNLOCKED;
uint8_t txFrame[FRAME_BYTES];
int16_t playback[PLAYBACK_CAPACITY];
volatile uint32_t playWrite = 0;
volatile uint32_t playRead = 0;

volatile bool wsConnected = false;
volatile bool registered = false;
volatile bool floorGranted = false;
volatile bool pttWasPressed = false;
uint32_t sequenceNo = 0;
uint32_t lastHeartbeat = 0;
uint32_t lastStatus = 0;
uint32_t nextPlaybackAt = 0;
int32_t micBaselineQ8 = 2048L * 256;
uint32_t txFrames = 0, rxFrames = 0, rxDrops = 0, rxLastSequence = 0;
uint32_t rxGapFrames = 0;
volatile bool websocketStarted = false;
volatile bool configError = false;
#define LOGF(...) do { if (logMutex && xSemaphoreTakeRecursive(logMutex, pdMS_TO_TICKS(100)) == pdTRUE) { Serial.printf(__VA_ARGS__); Serial.flush(); xSemaphoreGiveRecursive(logMutex); } } while (0)
#define LOGLN(x) do { if (logMutex && xSemaphoreTakeRecursive(logMutex, pdMS_TO_TICKS(100)) == pdTRUE) { Serial.println(x); Serial.flush(); xSemaphoreGiveRecursive(logMutex); } } while (0)


static bool rootCaConfigured() { return strstr(ROOT_CA_PEM, "BEGIN CERTIFICATE") != nullptr; }

void sendControl(const char* type, const char* value = nullptr) {
  if (!wsConnected || !wsMutex || xSemaphoreTakeRecursive(wsMutex, pdMS_TO_TICKS(100)) != pdTRUE) return;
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
  xSemaphoreGiveRecursive(wsMutex);
}

void onWebSocketEvent(WStype_t type, uint8_t* payload, size_t length) {
  switch (type) {
    case WStype_CONNECTED:
      wsConnected = true;
      websocketStarted = true;
      registered = false;
      floorGranted = false;
      LOGF("[WSS] Connected to wss://%s%s\n", WS_HOST, WS_PATH);
      sendControl("register");
      break;
    case WStype_DISCONNECTED:
      wsConnected = false;
      registered = false;
      floorGranted = false;
      LOGLN("[WSS] Disconnected; auto-reconnect enabled");
      break;
    case WStype_ERROR:
      LOGF("[WSS] ERROR length=%u\n", (unsigned)length);
      break;
    case WStype_TEXT: {
      char textBuffer[256];
      size_t copyLength = length < sizeof(textBuffer) - 1 ? length : sizeof(textBuffer) - 1;
      memcpy(textBuffer, payload, copyLength);
      textBuffer[copyLength] = '\0';
      String text(textBuffer);
      if (text.indexOf("\"registered\"") >= 0) {
        registered = true;
        LOGLN("[AUTH] Device registered");
      } else if (text.indexOf("\"granted\"") >= 0) {
        floorGranted = true;
        LOGLN("[PTT] Floor granted");
      } else if (text.indexOf("\"busy\"") >= 0) {
        floorGranted = false;
        LOGLN("[PTT] Channel busy");
      } else if (text.indexOf("\"released\"") >= 0 || text.indexOf("\"free\"") >= 0) {
        floorGranted = false;
      } else if (text.indexOf("\"error\"") >= 0) {
        LOGF("[SERVER] %s\n", text.c_str());
      }
      break;
    }
    case WStype_BIN: {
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
    }
    default:
      break;
  }
}

void connectNetwork() {
  WiFi.mode(WIFI_STA);
  WiFi.setSleep(false);
  WiFi.setAutoReconnect(true);
  LOGLN("[WIFI] Driver initialized");
}

bool clockIsValid() { return time(nullptr) > 1700000000; }

void syncClock() {
  configTime(0, 0, "pool.ntp.org", "time.nist.gov");
  const uint32_t started = millis();
  while (!clockIsValid() && millis() - started < 15000) { delay(250); LOGF("."); }
  LOGLN(clockIsValid() ? "\n[TLS] NTP clock synchronized" : "\n[TLS] NTP synchronization timed out");
}

static void validateConfig() {
  if (DEVICE_TOKEN == nullptr || DEVICE_TOKEN[0] == 0 || strcmp(DEVICE_TOKEN, "SET_LOCAL_DEVICE_TOKEN") == 0) { LOGLN("[CONFIG] DEVICE_TOKEN is missing."); configError = true; }
  if (strstr(WS_HOST, "YOUR-SERVICE") != nullptr) { LOGLN("[CONFIG] WS_HOST is still a placeholder."); configError = true; }
#if USE_TLS && TLS_VERIFY
  if (!rootCaConfigured()) { LOGLN("[CONFIG] TLS_VERIFY=1 but root_ca.h has no BEGIN CERTIFICATE."); configError = true; }
#endif
}

void probeServer() {
#if USE_TLS
  WiFiClientSecure probe;
#if TLS_VERIFY
  probe.setCACert(ROOT_CA_PEM);
#else
  probe.setInsecure();
#endif
  probe.setTimeout(10000);
  if (probe.connect(WS_HOST, WS_PORT)) LOGF("[NET] TLS probe %s:%u OK\n", WS_HOST, WS_PORT);
  else { char errorText[128] = {}; int errorCode = probe.lastError(errorText, sizeof(errorText)); LOGF("[NET] TLS probe %s:%u FAILED code=%d error=%s\n", WS_HOST, WS_PORT, errorCode, errorText); }
  probe.stop();
#else
  WiFiClient probe; probe.setTimeout(10000);
  if (probe.connect(WS_HOST, WS_PORT)) LOGF("[NET] TCP probe %s:%u OK\n", WS_HOST, WS_PORT); else LOGLN("[NET] TCP probe FAILED");
  probe.stop();
#endif
}

void startWebSocket() {
  if (configError) return;
  snprintf(authHeader, sizeof(authHeader), "Authorization: Bearer %s", DEVICE_TOKEN);
  ws.setExtraHeaders(authHeader);
  ws.setReconnectInterval(5000);
  ws.enableHeartbeat(15000, 5000, 2);
  ws.onEvent(onWebSocketEvent);
#if USE_TLS && TLS_VERIFY
  syncClock();
  if (!clockIsValid()) { LOGLN("[TLS] Refusing WSS until the ESP32 clock is valid."); return; }
  probeServer();
  websocketStarted = true;
  ws.beginSslWithCA(WS_HOST, WS_PORT, WS_PATH, ROOT_CA_PEM);
#elif USE_TLS
  LOGLN("[TLS] WARNING: certificate verification is disabled for bring-up.");
  probeServer();
  websocketStarted = true;
  ws.beginSSL(WS_HOST, WS_PORT, WS_PATH);
#else
  probeServer();
  websocketStarted = true;
  ws.begin(WS_HOST, WS_PORT, WS_PATH);
#endif
  LOGF("[WSS] Connecting to %s://%s:%u%s\n", USE_TLS ? "wss" : "ws", WS_HOST, WS_PORT, WS_PATH);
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
  if (wsMutex && xSemaphoreTakeRecursive(wsMutex, pdMS_TO_TICKS(100)) == pdTRUE) { sent = ws.sendBIN(txFrame, FRAME_BYTES); xSemaphoreGiveRecursive(wsMutex); }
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
  uint32_t lastWifiAttempt = millis() - 5000, lastProbe = 0;
  for (;;) {
    if (WiFi.status() != WL_CONNECTED) {
      websocketStarted = false; wsConnected = false; registered = false; floorGranted = false;
      if (millis() - lastWifiAttempt >= 5000) { lastWifiAttempt = millis(); WiFi.disconnect(); WiFi.begin(WIFI_SSID, WIFI_PASSWORD); LOGLN("[WIFI] retrying connection"); }
    } else {
      if (!wsConnected && !websocketStarted && !configError) startWebSocket();
      if (websocketStarted && !wsConnected && millis() - lastProbe >= 15000) { lastProbe = millis(); LOGLN("[WS] still not connected"); probeServer(); }
      if (wsMutex && xSemaphoreTakeRecursive(wsMutex, pdMS_TO_TICKS(100)) == pdTRUE) { ws.loop(); xSemaphoreGiveRecursive(wsMutex); }
    }
    vTaskDelay(pdMS_TO_TICKS(1));
  }
}

void setup() {
  Serial.begin(115200);
  logMutex = xSemaphoreCreateRecursiveMutex();
  wsMutex = xSemaphoreCreateRecursiveMutex();
  validateConfig();
  pinMode(PIN_PTT, INPUT_PULLUP); // button to GND = pressed
  pinMode(PIN_RED, OUTPUT);
  pinMode(PIN_GREEN, OUTPUT);
  analogReadResolution(12);
  analogSetPinAttenuation(PIN_MIC, ADC_11db);
  dacWrite(PIN_DAC, 128);
  LOGLN("\n=== LINKWIN WSS PTT ===");
  LOGLN("[PTT] GPIO13 to GND when pressed");
  connectNetwork();
  xTaskCreatePinnedToCore(networkTask, "network", 16384, nullptr, 3, &networkTaskHandle, 0);
  xTaskCreatePinnedToCore(captureTask, "capture", 8192, nullptr, 1, &captureTaskHandle, 1);
  xTaskCreatePinnedToCore(playbackTask, "playback", 4096, nullptr, 1, &playbackTaskHandle, 1);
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

  // Heartbeat also keeps the Render free service active while connected.
  if (wsConnected && millis() - lastHeartbeat >= 10000) {
    lastHeartbeat = millis();
    sendControl("heartbeat");
  }

  // Audio playback runs on the dedicated playback task.

  if (millis() - lastStatus >= 3000) {
    lastStatus = millis();
    LOGF("[STATUS] wifi=%d wss=%d registered=%d floor=%d ptt=%d tx=%lu rx=%lu drops=%lu gaps=%lu RSSI=%ld heap=%lu\n",
      WiFi.status() == WL_CONNECTED, wsConnected, registered, floorGranted, pressed,
      (unsigned long)txFrames, (unsigned long)rxFrames, (unsigned long)rxDrops, (unsigned long)rxGapFrames,
      WiFi.status() == WL_CONNECTED ? (long)WiFi.RSSI() : 0L, (unsigned long)ESP.getFreeHeap());
  }
}
