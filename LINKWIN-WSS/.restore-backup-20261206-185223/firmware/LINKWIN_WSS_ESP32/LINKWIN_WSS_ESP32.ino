// LINKWIN WSS PTT radio - ESP32 DevKit V1, analog MAX9814 mic + DAC -> PAM8403.
// Protocol: see docs/protocol.md (unchanged wire format: LWA1, 8 kHz, PCM16, 160-sample frames).
//
// v2 changes (see docs/reliability-and-audio.md):
//  * Self-healing network layer: WiFi + WSS state machine, backoff with jitter, end-to-end liveness
//    check, hard WS reset, task watchdog, heap guard and a last-resort automatic reboot.
//    A radio should never need a manual power-cycle after the relay restarts or WiFi drops.
//  * All WebSocket access happens in ONE task (no cross-core mutexes); PTT is a small state machine
//    that re-requests the floor after every reconnect.
//  * Audio: hardware-timer driven 16 kHz DAC output (2x linear-interpolated, noise-shaped 8-bit),
//    jitter buffer with pre-roll, packet-loss concealment, click-free underrun fade;
//    TX path with 16 kHz oversampled ADC + anti-alias filter, 120 Hz high-pass, AGC, noise gate and
//    soft limiter. The Arduino loop() no longer starves the audio tasks.

#define USE_TLS 1
#define TLS_VERIFY 0          // set 1 after pasting the real CA chain into root_ca.h
#define LIB_DEBUG 0           // set 1 for WebSockets library debug output (slows the serial port)
#define DAC_DIRECT_REG 1      // timer ISR uses the direct DAC register path; do not call dacWrite() from ISR

#include <Arduino.h>
#include <WiFi.h>
#include <driver/i2s.h>
#include <atomic>
#include <esp_task_wdt.h>
#include <esp_system.h>
#include <soc/rtc_io_reg.h>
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

#ifndef LINKWIN_DEVICE_ID
#define LINKWIN_DEVICE_ID ""
#endif
#ifndef LINKWIN_ROOM_ID
#define LINKWIN_ROOM_ID "default"
#endif
#ifndef LINKWIN_FALLBACK_SSID_1
#define LINKWIN_FALLBACK_SSID_1 ""
#endif
#ifndef LINKWIN_FALLBACK_SSID_2
#define LINKWIN_FALLBACK_SSID_2 ""
#endif
#ifndef LINKWIN_FALLBACK_SSID_3
#define LINKWIN_FALLBACK_SSID_3 ""
#endif

// ------------------------------------------------------------------ configuration
static const char* WIFI_SSID = WIFI_SSID_SECRET;
static const char* WIFI_PASSWORD = WIFI_PASSWORD_SECRET;
static const char* WS_HOST = "linkwin-wss-1.onrender.com";
static const uint16_t WS_PORT = USE_TLS ? 443 : 10000;
static const char* WS_PATH = "/ws";
static String deviceId;
static const char* ROOM_ID = LINKWIN_ROOM_ID;

constexpr uint8_t PIN_MIC = 34;
constexpr uint8_t PIN_DAC = 25;
constexpr uint8_t PIN_PTT = 13;
constexpr uint8_t PIN_TX_STOP = 12;  // active-low emergency transmit stop
constexpr adc1_channel_t MIC_ADC_CHANNEL = ADC1_CHANNEL_6; // GPIO34
constexpr i2s_port_t MIC_I2S_PORT = I2S_NUM_0;
constexpr uint8_t PIN_RED = 15;
constexpr uint8_t PIN_GREEN = 27;

// protocol constants (must match the relay)
constexpr uint32_t SAMPLE_RATE = 8000;
constexpr uint16_t FRAME_SAMPLES = 160;
constexpr size_t HEADER_BYTES = 12;
constexpr size_t FRAME_BYTES = HEADER_BYTES + FRAME_SAMPLES * 2;

// ---- audio tuning knobs
constexpr int32_t MIC_GAIN = 16;              // ADC counts -> 16-bit scale (same meaning as before)
constexpr int32_t HP_A_Q12 = 3727;            // 1st-order high-pass, ~120 Hz at 8 kHz (a = 0.91)
constexpr int32_t AGC_TARGET_PEAK = 16000;    // speech peaks are steered to this level (full scale = 32767)
constexpr int32_t AGC_MIN_Q8 = 128;           // 0.5x
constexpr int32_t AGC_MAX_Q8 = 512;          // 4x
constexpr int32_t GATE_OPEN_LEVEL = 400;      // envelope below this = background noise (post MIC_GAIN scale)
constexpr int32_t GATE_FLOOR_Q8 = 0;         // hard mute while the noise gate is closed
constexpr int32_t GATE_HOLD_SAMPLES = 1200;   // keep open 150 ms after speech
constexpr int32_t TX_FADE_IN_SAMPLES = 160;   // 20 ms ramp at the start of every transmission
constexpr int32_t SPK_GAIN_Q8 = 100;          // playback volume (256 = 1.0x). Raise to 384 if too quiet.
constexpr uint32_t RX_PREROLL_SAMPLES = 640;  // 80 ms jitter buffer before playback starts / resumes
constexpr uint32_t RX_HIGH_WATER_SAMPLES = 2400; // 300 ms: drop incoming frames above this (bounded latency)
constexpr uint32_t PLC_MAX_FRAMES = 0;        // do not repeat old speech; prevents audible echo after PTT release
constexpr uint32_t TX_MAX_BACKLOG_FRAMES = 4; // never let transmit latency exceed 80 ms

// ---- network / recovery tuning
constexpr uint32_t HEARTBEAT_MS = 10000;
constexpr uint32_t LIVENESS_TIMEOUT_MS = 25000;   // no frame of any kind from the relay -> link is dead
constexpr uint32_t REGISTER_RETRY_MS = 4000;
constexpr uint32_t WIFI_RETRY_MS = 12000;
constexpr uint32_t WS_HARD_RESET_MS = 90000;      // WS down this long (WiFi up) -> rebuild the client
constexpr uint32_t WS_DOWN_REBOOT_MS = 8UL * 60000;   // last resort: automatic restart
constexpr uint32_t WIFI_DOWN_REBOOT_MS = 10UL * 60000;
constexpr uint32_t MIN_MAX_ALLOC_FOR_TLS = 40000; // bytes; below this while offline the heap is too fragmented
constexpr uint32_t TASK_WDT_MS = 30000;           // must exceed the longest blocking TLS connect

// ------------------------------------------------------------------ helpers / logging
SemaphoreHandle_t logMutex;
#define LOGF(...) do { if (logMutex && xSemaphoreTake(logMutex, pdMS_TO_TICKS(50)) == pdTRUE) { Serial.printf(__VA_ARGS__); xSemaphoreGive(logMutex); } } while (0)
#define LOGLN(x) do { if (logMutex && xSemaphoreTake(logMutex, pdMS_TO_TICKS(50)) == pdTRUE) { Serial.println(x); xSemaphoreGive(logMutex); } } while (0)

RTC_DATA_ATTR static char restartWhy[32] = "";   // survives software resets, shown at next boot
RTC_DATA_ATTR static uint32_t bootCount = 0;

static void restartDevice(const char* why) {
  LOGF("[RESTART] %s\n", why);
  strncpy(restartWhy, why, sizeof(restartWhy) - 1);
  restartWhy[sizeof(restartWhy) - 1] = 0;
  delay(200);
  ESP.restart();
  for (;;) {}
}

static const char* resetReasonName(esp_reset_reason_t r) {
  switch (r) {
    case ESP_RST_POWERON: return "power-on";
    case ESP_RST_SW: return "software";
    case ESP_RST_PANIC: return "PANIC";
    case ESP_RST_INT_WDT: return "interrupt-wdt";
    case ESP_RST_TASK_WDT: return "task-wdt";
    case ESP_RST_WDT: return "other-wdt";
    case ESP_RST_BROWNOUT: return "BROWNOUT";
    default: return "other";
  }
}

static bool rootCaConfigured() { return strstr(ROOT_CA_PEM, "BEGIN CERTIFICATE") != nullptr; }

static void initDeviceId() {
  if (LINKWIN_DEVICE_ID[0] != 0) { deviceId = LINKWIN_DEVICE_ID; return; }
  const uint64_t mac = ESP.getEfuseMac();
  char id[16];
  snprintf(id, sizeof(id), "radio-%02X%02X%02X", (unsigned)((mac >> 16) & 0xff), (unsigned)((mac >> 8) & 0xff), (unsigned)(mac & 0xff));
  deviceId = id;
}

// ------------------------------------------------------------------ lock-free single-producer/single-consumer ring
// head is written only by the producer, tail only by the consumer; safe across cores and ISRs.
template <size_t N>
struct SpscRing {
  static_assert((N & (N - 1)) == 0, "N must be a power of two");
  int16_t data[N];
  std::atomic<uint32_t> head{0};
  std::atomic<uint32_t> tail{0};
  inline __attribute__((always_inline)) uint32_t size() const { return head.load(std::memory_order_acquire) - tail.load(std::memory_order_acquire); }
  inline __attribute__((always_inline)) bool push(int16_t v) {
    uint32_t h = head.load(std::memory_order_relaxed), t = tail.load(std::memory_order_acquire);
    if (h - t >= N) return false;
    data[h & (N - 1)] = v;
    head.store(h + 1, std::memory_order_release);
    return true;
  }
  inline __attribute__((always_inline)) bool pop(int16_t& v) {
    uint32_t t = tail.load(std::memory_order_relaxed), h = head.load(std::memory_order_acquire);
    if (t == h) return false;
    v = data[t & (N - 1)];
    tail.store(t + 1, std::memory_order_release);
    return true;
  }
  inline __attribute__((always_inline)) void flushConsumer() { tail.store(head.load(std::memory_order_acquire), std::memory_order_release); }
};

SpscRing<4096> rxRing;   // network task -> DAC ISR   (512 ms capacity)
SpscRing<2048> txRing;   // capture task -> network task (256 ms capacity)

// ------------------------------------------------------------------ shared state
WebSocketsClient ws;                    // touched ONLY by networkTask
char authHeader[96];
TaskHandle_t networkTaskHandle, captureTaskHandle;
hw_timer_t* audioTimer = nullptr;

volatile bool pttPressed = false;       // loop task -> everyone (debounced)
volatile bool pttRawPressed = false;   // loop task -> audio tasks (fast safety gate)
volatile bool txStopPressed = false;    // GPIO12 active-low transmit kill switch
std::atomic<bool> txActive{false};      // network task -> ISR/capture: floor granted and button held
std::atomic<uint32_t> rxFlushEpoch{0};   // bump to ask the ISR to drop buffered playback
volatile bool wsConnected = false, registered = false, floorGranted = false, floorDenied = false;
volatile bool configError = false;

volatile uint32_t statTxFrames = 0, statRxFrames = 0, statRxDrops = 0, statRxGaps = 0, statRxLate = 0, statPlc = 0;
volatile uint32_t statTxDrops = 0, statCapOverruns = 0, statReconnects = 0, statHardResets = 0, statLastWsErr = 0;
volatile uint32_t isrUnderruns = 0;
static bool micAdcReady = false;
static bool micAdcEnabled = false;

// ------------------------------------------------------------------ playback: 16 kHz hardware-timer ISR
// Every 8 kHz sample is played twice (linear interpolation at the half step) which removes most of the
// 8 kHz imaging hiss of a plain DAC. First-order error feedback pushes 8-bit quantisation noise up in
// frequency, away from the speech band. On underrun the output fades to silence instead of clicking.
static int32_t isrPrev = 0, isrCur = 0, isrNsErr = 0;
static uint8_t isrPhase = 0;
static bool isrPlaying = false;
static uint32_t isrSeenEpoch = 0;

static inline __attribute__((always_inline)) void dacOut(uint8_t v) {
#if DAC_DIRECT_REG
  SET_PERI_REG_BITS(RTC_IO_PAD_DAC1_REG, RTC_IO_PDAC1_DAC, v, RTC_IO_PDAC1_DAC_S);
#else
  dacWrite(PIN_DAC, v);
#endif
}

void IRAM_ATTR audioIsr() {
  int32_t out;
  // Half-duplex safety: while PTT is pressed the speaker must be silent.
  // Do this in the ISR so no already-buffered RX audio can leak through.
  if (pttPressed) {
    if (isrPhase == 0) {
      uint32_t epoch = rxFlushEpoch.load(std::memory_order_acquire);
      if (epoch != isrSeenEpoch) isrSeenEpoch = epoch;
      rxRing.flushConsumer();
      isrPlaying = false;
      isrPrev = 0;
      isrCur = 0;
    }
    out = 0;
  } else if (isrPhase == 0) {
    uint32_t epoch = rxFlushEpoch.load(std::memory_order_acquire);
    if (epoch != isrSeenEpoch) { isrSeenEpoch = epoch; rxRing.flushConsumer(); isrPlaying = false; }
    if (!isrPlaying && rxRing.size() >= RX_PREROLL_SAMPLES) isrPlaying = true;
    int16_t s = 0;
    bool have = false;
    if (isrPlaying) {
      if (rxRing.pop(s)) have = true;
      else { isrPlaying = false; ++isrUnderruns; }      // empty: re-buffer before resuming
    }
    isrPrev = isrCur;
    isrCur = have ? (int32_t)s : (isrCur * 7) / 8;      // fade, don't click
    out = (isrPrev + isrCur) >> 1;
  } else {
    out = isrCur;
  }
  isrPhase ^= 1;

  int32_t x = out + isrNsErr;
  int32_t d = 128 + ((x + 128) >> 8);
  if (d < 0) d = 0; else if (d > 255) d = 255;
  int32_t err = x - ((d - 128) << 8);
  isrNsErr = err > 256 ? 256 : (err < -256 ? -256 : err);
  dacOut((uint8_t)d);

}

static inline int32_t softClip(int32_t x) {
  const int32_t K = 22000;
  if (x > K) { x = K + ((x - K) >> 2); if (x > 32767) x = 32767; }
  else if (x < -K) { x = -K + ((x + K) >> 2); if (x < -32768) x = -32768; }
  return x;
}

// ---- receive side (runs in the network task = single producer)
static bool rxHaveSeq = false;
static uint32_t rxLastSeq = 0;
static int16_t rxLastFrame[FRAME_SAMPLES];

static void rxPushSamples(const int16_t* s, int32_t gainQ8) {
  for (uint16_t i = 0; i < FRAME_SAMPLES; ++i) rxRing.push((int16_t)softClip((s[i] * gainQ8) >> 8));
}

static void rxResetStream() { rxHaveSeq = false; rxFlushEpoch.fetch_add(1); }

static void rxHandleFrame(const uint8_t* p) {
  uint32_t seq = (uint32_t)p[4] | ((uint32_t)p[5] << 8) | ((uint32_t)p[6] << 16) | ((uint32_t)p[7] << 24);
  if (pttPressed) { rxHaveSeq = false; return; }            // half duplex: don't play while transmitting
  if (rxHaveSeq) {
    int32_t delta = (int32_t)(seq - rxLastSeq);
    if (delta <= 0) { ++statRxLate; return; }               // duplicate / reordered
    if (delta > 1) {
      statRxGaps += (uint32_t)(delta - 1);
      if ((uint32_t)(delta - 1) <= PLC_MAX_FRAMES) {        // packet-loss concealment: fading repeat of the last frame
        for (int32_t k = 0; k < delta - 1; ++k) { rxPushSamples(rxLastFrame, SPK_GAIN_Q8 * (k == 0 ? 180 : 100) / 256); ++statPlc; }
      }
    }
  }
  if (rxRing.size() + FRAME_SAMPLES > RX_HIGH_WATER_SAMPLES) { ++statRxDrops; rxLastSeq = seq; rxHaveSeq = true; return; }
  int16_t samples[FRAME_SAMPLES];
  for (uint16_t i = 0; i < FRAME_SAMPLES; ++i) samples[i] = (int16_t)((uint16_t)p[HEADER_BYTES + i * 2] | ((uint16_t)p[HEADER_BYTES + i * 2 + 1] << 8));
  memcpy(rxLastFrame, samples, sizeof(samples));
  rxPushSamples(samples, SPK_GAIN_Q8);
  rxLastSeq = seq; rxHaveSeq = true; ++statRxFrames;
}

// ------------------------------------------------------------------ capture: 16 kHz ADC -> 8 kHz clean voice
static int32_t hpX, hpY, txEnv, gateGain, agcGain, txFade;
static int32_t gateHold;

static void txDspReset(int32_t firstSample) {
  hpX = firstSample; hpY = 0;                 // start with zero DC step -> no pop when PTT is pressed
  txEnv = 0; gateGain = 256; agcGain = 256; gateHold = 0; txFade = 0;
}

static int16_t txProcess(int32_t x) {
  int32_t y = (HP_A_Q12 * (hpY + x - hpX)) >> 12;       // DC / rumble removal
  hpX = x; hpY = y;
  int32_t ax = y < 0 ? -y : y;
  txEnv = ax > txEnv ? ax : txEnv - ((txEnv >> 9) + 1);  // fast attack, ~60 ms release
  if (txEnv < 0) txEnv = 0;

  bool speech = txEnv > GATE_OPEN_LEVEL;
  if (speech) gateHold = GATE_HOLD_SAMPLES; else if (gateHold > 0) --gateHold;
  int32_t gateTarget = gateHold > 0 ? 256 : GATE_FLOOR_Q8;
  if (gateGain < gateTarget) { gateGain += 16; if (gateGain > gateTarget) gateGain = gateTarget; }   // open in 2 ms
  else if (gateGain > gateTarget) { gateGain -= 1; }                                                 // close in ~27 ms

  int32_t desired = txEnv > 200 ? (AGC_TARGET_PEAK * 256) / txEnv : agcGain;
  if (desired < AGC_MIN_Q8) desired = AGC_MIN_Q8; else if (desired > AGC_MAX_Q8) desired = AGC_MAX_Q8;
  if (desired < agcGain) agcGain -= (agcGain - desired + 7) >> 3;                 // loud: back off within ~1 ms
  else if (txEnv > 2 * GATE_OPEN_LEVEL) agcGain += (desired - agcGain + 1023) >> 10;  // quiet speech: rise over ~130 ms; never boosts hiss/hum

  int32_t o = (y * agcGain) >> 8;
  o = (o * gateGain) >> 8;
  if (txFade < TX_FADE_IN_SAMPLES) { o = o * txFade / TX_FADE_IN_SAMPLES; ++txFade; }
  return (int16_t)softClip(o);
}

static void initMicAdc() {
  // DMA-backed ADC input: the reference walkie-talkie project uses this
  // instead of calling analogRead() on every audio tick.
  i2s_config_t cfg = {};
  cfg.mode = (i2s_mode_t)(I2S_MODE_MASTER | I2S_MODE_RX | I2S_MODE_ADC_BUILT_IN);
  cfg.sample_rate = 16000;
  cfg.bits_per_sample = I2S_BITS_PER_SAMPLE_16BIT;
  cfg.channel_format = I2S_CHANNEL_FMT_ONLY_LEFT;
#if ESP_IDF_VERSION >= ESP_IDF_VERSION_VAL(4, 2, 0)
  cfg.communication_format = I2S_COMM_FORMAT_STAND_MSB;
#else
  cfg.communication_format = I2S_COMM_FORMAT_I2S_LSB;
#endif
  cfg.intr_alloc_flags = ESP_INTR_FLAG_LEVEL1;
  cfg.dma_buf_count = 4;
  cfg.dma_buf_len = 128;
  cfg.use_apll = false;
  cfg.tx_desc_auto_clear = false;
  cfg.fixed_mclk = 0;
  if (i2s_driver_install(MIC_I2S_PORT, &cfg, 0, nullptr) != ESP_OK) {
    LOGLN("[AUDIO] ADC DMA install failed");
    return;
  }
  if (i2s_set_adc_mode(ADC_UNIT_1, MIC_ADC_CHANNEL) != ESP_OK) {
    LOGLN("[AUDIO] ADC DMA channel setup failed");
    i2s_driver_uninstall(MIC_I2S_PORT);
    return;
  }
  micAdcReady = true;
  LOGLN("[AUDIO] ADC DMA ready");
}
void captureTask(void*) {
  int16_t samples[128];
  int32_t a = 0, b = 0;
  uint8_t phase = 0;
  bool primed = false;
  for (;;) {
    const bool capture = !txStopPressed && pttRawPressed && pttPressed && txActive.load(std::memory_order_relaxed);
    if (!capture) {
      if (micAdcEnabled) { i2s_adc_disable(MIC_I2S_PORT); micAdcEnabled = false; }
      primed = false;
      vTaskDelay(pdMS_TO_TICKS(2));
      continue;
    }
    if (!micAdcReady) { ++statCapOverruns; vTaskDelay(pdMS_TO_TICKS(2)); continue; }
    if (!micAdcEnabled) {
      i2s_zero_dma_buffer(MIC_I2S_PORT);
      if (i2s_adc_enable(MIC_I2S_PORT) != ESP_OK) { ++statCapOverruns; vTaskDelay(pdMS_TO_TICKS(2)); continue; }
      micAdcEnabled = true;
      primed = false;
    }
    size_t bytesRead = 0;
    if (i2s_read(MIC_I2S_PORT, samples, sizeof(samples), &bytesRead, pdMS_TO_TICKS(100)) != ESP_OK) { ++statCapOverruns; continue; }
    const int count = (int)(bytesRead / sizeof(int16_t));
    for (int i = 0; i < count; ++i) {
      // ESP32 built-in ADC samples are packed in the low 12 bits. Center them
      // before the existing high-pass/AGC chain; DMA supplies the timing.
      const int32_t c = 2048 - ((uint16_t)samples[i] & 0x0fff);
      if (!primed) { a = b = c; primed = true; phase = 0; txDspReset(c * MIC_GAIN); }
      phase ^= 1;
      if (phase == 1) {
        const int32_t x = ((a + 2 * b + c) * MIC_GAIN) / 4;
        if (!txRing.push(txProcess(x))) ++statTxDrops;
      }
      a = b; b = c;
    }
  }
}

// ------------------------------------------------------------------ network task (owns WiFi + the WebSocket)
static uint32_t lastRxAt = 0, lastHeartbeatAt = 0, registerSentAt = 0, floorReqAt = 0;
static uint32_t pttNextId = 0, currentStartId = 0, currentStopId = 0, lastFloorReplyId = 0, staleFloorReplyCount = 0;
static uint32_t wsDownSince = 0, wifiDownSince = 0, wifiAttemptAt = 0, lastHardResetAt = 0, lastBackoffUpdate = 0, heapLowSince = 0;
static uint32_t replacementBackoffUntil = 0;
static uint8_t registerTries = 0;
static bool floorRequested = false;
static bool startRequestActive = false;
static bool startAccepted = false;
static bool previousWant = false;
static bool stopPending = false;
static uint32_t stopLastAttemptAt = 0;
static uint32_t nextStartAttemptAt = 0;
static uint32_t lastPttControlAt = 0;
static uint32_t txSeq = 0;
static uint8_t txFrame[FRAME_BYTES];
static bool wsBegun = false;
static volatile uint8_t lastWifiReason = 0;
static String wifiTargetSsid;
static String wifiCandidates[128];
static uint16_t wifiCandidateCount = 0, wifiCandidateIndex = 0;

static bool sendTextOk(const char* msg) {
  return wsConnected && ws.sendTXT(msg);
}

static void sendText(const char* msg) {
  if (wsConnected) ws.sendTXT(msg);
}

static void sendRegister() {
  char msg[128];
  snprintf(msg, sizeof(msg), "{\"type\":\"register\",\"deviceId\":\"%s\",\"room\":\"%s\"}", deviceId.c_str(), ROOM_ID);
  sendText(msg);
  registerSentAt = millis();
}

static bool sendPtt(const char* state, uint32_t id) {
  const uint32_t now = millis();
  if (lastPttControlAt != 0 && now - lastPttControlAt < 334) {
    LOGF("[PTT] %s deferred by control rate limit\n", state);
    return false;
  }
  lastPttControlAt = now;
  char msg[96];
  snprintf(msg, sizeof(msg), "{\"type\":\"ptt\",\"state\":\"%s\",\"id\":%lu}", state, (unsigned long)id);
  LOGF("[PTT] -> %s id=%lu\n", state, (unsigned long)id);
  bool ok = sendTextOk(msg);
  if (!ok) LOGF("[PTT] sendTXT failed for %s id=%lu\n", state, (unsigned long)id);
  return ok;
}

// Everything that must happen whenever the link goes away, for ANY reason. Idempotent.
static void onLinkDown(const char* why) {
  if (wsConnected) LOGF("[WSS] link down: %s\n", why);
  wsConnected = false; registered = false;
  floorRequested = false; floorGranted = false; floorDenied = false; startRequestActive = false; startAccepted = false; previousWant = false;
  stopPending = false; stopLastAttemptAt = 0; lastPttControlAt = 0; currentStartId = 0; currentStopId = 0;
  txActive.store(false);
  rxResetStream();
  if (wsDownSince == 0) wsDownSince = millis();
}

static void forceReconnect(const char* why) {
  LOGF("[WSS] forcing reconnect: %s\n", why);
  ws.disconnect();
  onLinkDown(why);
}

static bool readJsonUint32(const char* t, const char* key, uint32_t& out) {
  char needle[24]; snprintf(needle, sizeof(needle), "\"%s\":", key);
  const char* p = strstr(t, needle); if (!p) return false; p += strlen(needle);
  while (*p == ' ' || *p == '\t') ++p;
  if (*p < '0' || *p > '9') return false;
  out = strtoul(p, nullptr, 10); return true;
}
static bool readJsonBool(const char* t, const char* key, bool& out) {
  char needle[32]; snprintf(needle, sizeof(needle), "\"%s\":", key);
  const char* p = strstr(t, needle); if (!p) return false; p += strlen(needle);
  while (*p == ' ' || *p == '\t') ++p;
  if (strncmp(p, "true", 4) == 0) { out = true; return true; }
  if (strncmp(p, "false", 5) == 0) { out = false; return true; }
  return false;
}
static void handleHeartbeatAck(const char* t) {
  bool youHaveFloor = false;
  if (!readJsonBool(t, "youHaveFloor", youHaveFloor)) return;
  if (!pttPressed && youHaveFloor) {
    if (!stopPending) currentStopId = ++pttNextId;
    stopPending = true; txActive.store(false);
    LOGF("[PTT] heartbeat says floor held while button is up; queuing stop id=%lu\n", (unsigned long)currentStopId);
  } else if (pttPressed && startAccepted && !youHaveFloor) {
    floorRequested = false; floorGranted = false; floorDenied = false;
    startRequestActive = false; startAccepted = false; txActive.store(false);
    LOGF("[PTT] heartbeat says floor is not held; cleared local floor state\n");
  }
}
static bool floorReplyIdAccepted(const char* t, bool allowLegacy) {
  uint32_t id = 0;
  if (!readJsonUint32(t, "id", id)) return allowLegacy;
  lastFloorReplyId = id;
  if (id != currentStartId) { ++staleFloorReplyCount; LOGF("[PTT] stale floor reply ignored id=%lu current=%lu\n", (unsigned long)id, (unsigned long)currentStartId); return false; }
  return true;
}
static void handleServerText(const char* t) {
  if (strstr(t, "\"type\":\"registered\"")) {
    registered = true; registerTries = 0; LOGLN("[AUTH] Device registered");
  } else if (strstr(t, "\"type\":\"heartbeat_ack\"")) {
    handleHeartbeatAck(t);
  } else if (strstr(t, "\"type\":\"floor\"")) {
    if (strstr(t, "\"state\":\"free\"")) {
      // Do not flush receive audio while this radio is physically transmitting.
      // A delayed remote release must not disturb the active local talker.
      if (!pttPressed) {
        rxResetStream(); floorDenied = false;
        LOGLN("[RX] Remote PTT released; playback flushed");
      } else {
        LOGLN("[RX] Remote PTT released while local PTT held; ignored");
      }
    } else if (strstr(t, "\"state\":\"granted\"")) {
      if (!floorReplyIdAccepted(t, true)) return;
      floorGranted = true; floorDenied = false; floorRequested = false; startRequestActive = true; startAccepted = true;
      LOGLN("[PTT] Floor granted");
    } else if (strstr(t, "\"state\":\"busy\"")) {
      if (!floorReplyIdAccepted(t, true)) return;
      floorGranted = false; floorDenied = true; floorRequested = false; startRequestActive = false; startAccepted = false; txActive.store(false);
      LOGLN("[PTT] Channel busy");
    } else if (strstr(t, "\"state\":\"released\"")) {
      uint32_t id = 0;
      if (readJsonUint32(t, "id", id)) { lastFloorReplyId = id; if (id != currentStopId) { ++staleFloorReplyCount; LOGF("[PTT] stale release reply ignored id=%lu current=%lu\n", (unsigned long)id, (unsigned long)currentStopId); return; } }
      floorRequested = false; floorGranted = false; startRequestActive = false; startAccepted = false; stopPending = false; txActive.store(false);
      floorDenied = pttPressed;
      if (floorDenied) LOGF("[PTT] Floor revoked by relay: %s\n", t); else LOGLN("[PTT] Floor released");
    }
  } else if (strstr(t, "\"type\":\"error\"")) {
    if (strstr(t, "replaced_by_new_connection")) {
      LOGLN("[WSS] replaced_by_new_connection; backing off 30 seconds without blocking network task");
      floorRequested = false; floorGranted = false; floorDenied = false; startRequestActive = false; startAccepted = false; stopPending = false; txActive.store(false);
      replacementBackoffUntil = millis() + 30000;
      ws.disconnect();
    }
    LOGF("[SERVER] %s\n", t);
  } else if (strstr(t, "\"type\":\"bye\"")) {
    LOGLN("[SERVER] relay is restarting; will reconnect");
  }
}
void onWebSocketEvent(WStype_t type, uint8_t* payload, size_t length) {
  switch (type) {
    case WStype_CONNECTED:
      wsConnected = true; registered = false; floorGranted = false; floorDenied = false; floorRequested = false;
      wsDownSince = 0; ++statReconnects; registerTries = 1;
      lastRxAt = millis(); lastHeartbeatAt = millis();
      LOGF("[WSS] Connected to wss://%s%s\n", WS_HOST, WS_PATH);
      rxResetStream();
      sendRegister();
      break;
    case WStype_DISCONNECTED:
      onLinkDown("disconnected");
      break;
    case WStype_ERROR:
      ++statLastWsErr;
      LOGF("[WSS] ERROR length=%u\n", (unsigned)length);
      break;
    case WStype_TEXT: {
      lastRxAt = millis();
      char buf[200];
      size_t n = length < sizeof(buf) - 1 ? length : sizeof(buf) - 1;
      memcpy(buf, payload, n); buf[n] = 0;
      handleServerText(buf);
      break;
    }
    case WStype_BIN:
      lastRxAt = millis();
      if (length == FRAME_BYTES && memcmp(payload, "LWA1", 4) == 0) {
        uint16_t samples = (uint16_t)payload[8] | ((uint16_t)payload[9] << 8);
        uint16_t rate = (uint16_t)payload[10] | ((uint16_t)payload[11] << 8);
        if (samples == FRAME_SAMPLES && rate == SAMPLE_RATE) rxHandleFrame(payload);
      }
      break;
    case WStype_PING:
    case WStype_PONG:
      lastRxAt = millis();
      break;
    default:
      break;
  }
}

static bool clockIsValid() { return time(nullptr) > 1700000000; }

static void syncClock() {
  configTime(0, 0, "pool.ntp.org", "time.nist.gov");
  const uint32_t started = millis();
  while (!clockIsValid() && millis() - started < 15000) { vTaskDelay(pdMS_TO_TICKS(250)); esp_task_wdt_reset(); }
  LOGLN(clockIsValid() ? "[TLS] NTP clock synchronized" : "[TLS] NTP synchronization timed out");
}

static void wsStart() {
  if (configError) return;
#if USE_TLS && TLS_VERIFY
  if (!clockIsValid()) { syncClock(); if (!clockIsValid()) { LOGLN("[TLS] Refusing WSS until the ESP32 clock is valid."); return; } }
#endif
  snprintf(authHeader, sizeof(authHeader), "Authorization: Bearer %s", DEVICE_TOKEN);
  ws.setExtraHeaders(authHeader);
  ws.onEvent(onWebSocketEvent);
  ws.setReconnectInterval(2000);
  ws.enableHeartbeat(15000, 5000, 2);   // WebSocket-level ping; the app-level liveness check below is the real safety net
#if USE_TLS && TLS_VERIFY
  ws.beginSslWithCA(WS_HOST, WS_PORT, WS_PATH, ROOT_CA_PEM);
#elif USE_TLS
  ws.beginSSL(WS_HOST, WS_PORT, WS_PATH);
#else
  ws.begin(WS_HOST, WS_PORT, WS_PATH);
#endif
  wsBegun = true;
  LOGF("[WSS] Connecting to %s://%s:%u%s\n", USE_TLS ? "wss" : "ws", WS_HOST, WS_PORT, WS_PATH);
}

// Reconnect spacing grows with how long we have been offline; random jitter prevents every radio from
// hitting a freshly-woken Render instance in the same millisecond.
static uint32_t backoffFor(uint32_t downMs) {
  uint32_t base = downMs < 20000 ? 2000 : (downMs < 90000 ? 5000 : 10000);
  return base + (esp_random() % 1000);
}

static void addWifiCandidate(const String& ssid) {
  if (ssid.isEmpty() || wifiCandidateCount >= 128) return;
  for (uint8_t i = 0; i < wifiCandidateCount; ++i) if (wifiCandidates[i] == ssid) return;
  wifiCandidates[wifiCandidateCount++] = ssid;
}

static void buildWifiCandidates() {
  wifiCandidateCount = 0;
  wifiCandidateIndex = 0;
  // The configured network is always attempted first.
  addWifiCandidate(String(WIFI_SSID));
  int count = WiFi.scanNetworks(false, true);
  if (count < 0) count = 0;
  for (int i = 0; i < count && wifiCandidateCount < 128; ++i) addWifiCandidate(WiFi.SSID(i));
  LOGF("[WIFI] scan found %d networks; %u candidates\n", count, (unsigned)wifiCandidateCount);
  WiFi.scanDelete();
}
static void startWifiAttempt(uint32_t now) {
  WiFi.setAutoReconnect(false);
  WiFi.disconnect(false, false);
  vTaskDelay(pdMS_TO_TICKS(250));
  WiFi.mode(WIFI_STA);
  if (wifiCandidateIndex >= wifiCandidateCount) buildWifiCandidates();
  wifiTargetSsid = wifiCandidates[wifiCandidateIndex++];
  LOGF("[WIFI] trying SSID: %s\n", wifiTargetSsid.c_str());
  WiFi.begin(wifiTargetSsid.c_str(), WIFI_PASSWORD);
  WiFi.setAutoReconnect(true);
  wifiAttemptAt = now;
}
static void maintainWifi(uint32_t now) {
  if (WiFi.status() == WL_CONNECTED) {
    if (wifiDownSince != 0) { LOGF("[WIFI] back online, SSID %s, IP %s RSSI %d\n", wifiTargetSsid.c_str(), WiFi.localIP().toString().c_str(), WiFi.RSSI()); wifiDownSince = 0; }
    return;
  }
  if (wifiDownSince == 0) { wifiDownSince = now; LOGF("[WIFI] connection lost (reason %u)\n", (unsigned)lastWifiReason); }
  if (wsConnected) forceReconnect("wifi lost");
  if (now - wifiAttemptAt >= WIFI_RETRY_MS) startWifiAttempt(now);
  if (now - wifiDownSince > WIFI_DOWN_REBOOT_MS) restartDevice("wifi down too long");
}
static void maintainWebSocket(uint32_t now) {
  if (!wsBegun) { if (!configError) wsStart(); return; }

  if (wsConnected) {
    heapLowSince = 0;
    if (now - lastRxAt > LIVENESS_TIMEOUT_MS) { forceReconnect("no data from relay"); return; }   // half-open / relay silently gone
    if (now - lastHeartbeatAt >= HEARTBEAT_MS) { lastHeartbeatAt = now; if (registered) sendText("{\"type\":\"heartbeat\"}"); }
    if (!registered && now - registerSentAt >= REGISTER_RETRY_MS) {
      if (++registerTries > 3) { forceReconnect("registration not acknowledged"); return; }
      LOGLN("[AUTH] register retry");
      sendRegister();
    }
    return;
  }

  // ---- not connected, WiFi is up
  uint32_t down = now - wsDownSince;
  if (now - lastBackoffUpdate >= 1000) { lastBackoffUpdate = now; ws.setReconnectInterval(backoffFor(down)); }

  if (down > WS_HARD_RESET_MS && now - lastHardResetAt > WS_HARD_RESET_MS) {   // library wedged? rebuild it
    lastHardResetAt = now; ++statHardResets;
    LOGF("[WSS] hard reset #%lu after %lu s offline\n", (unsigned long)statHardResets, (unsigned long)(down / 1000));
    ws.disconnect();
    vTaskDelay(pdMS_TO_TICKS(200));
    wsStart();
  }
  if (down > 20000) {   // TLS needs a large contiguous block; if the heap is too fragmented only a reboot fixes it
    if (ESP.getMaxAllocHeap() < MIN_MAX_ALLOC_FOR_TLS) { if (heapLowSince == 0) heapLowSince = now; else if (now - heapLowSince > 15000) restartDevice("heap fragmented"); }
    else heapLowSince = 0;
  }
  if (down > WS_DOWN_REBOOT_MS) restartDevice("relay unreachable too long");
}

// Floor handling is a small state machine driven by the button; it re-requests the floor after every reconnect.
static void queueStop() {
  if (!stopPending) currentStopId = ++pttNextId;
  stopPending = true;
  floorRequested = false; floorGranted = false; floorDenied = false;
  startRequestActive = false; startAccepted = false; currentStartId = 0; txActive.store(false);
}
static void pumpPtt(uint32_t now) {
  const bool want = pttPressed && !txStopPressed;
  if (want && !previousWant) {
    nextStartAttemptAt = now;
    floorDenied = false;
    if (!stopPending) { floorRequested = false; floorGranted = false; startRequestActive = false; startAccepted = false; txActive.store(false); }
  }
  previousWant = want;
  if (!(wsConnected && registered)) { txActive.store(false); return; }

  if (stopPending) {
    if (stopLastAttemptAt == 0 || now - stopLastAttemptAt >= 200) {
      stopLastAttemptAt = now;
      if (sendPtt("stop", currentStopId)) { stopPending = false; stopLastAttemptAt = 0; }
    }
    txActive.store(false);
    if (stopPending) return;
  }

  if (!want) {
    if (floorRequested || floorGranted || floorDenied || startRequestActive || startAccepted) queueStop();
    return;
  }

  if (!startRequestActive && !floorGranted && !floorDenied && now >= nextStartAttemptAt) {
    // Reserve an ID only after the control message is actually sent. A rate-limited
    // button must not create phantom requests or stale replies.
    const uint32_t id = pttNextId + 1;
    if (sendPtt("start", id)) {
      pttNextId = id; currentStartId = id;
      startRequestActive = true; floorRequested = true; floorReqAt = now;
    }
    nextStartAttemptAt = now + 334;
  } else if (startRequestActive && floorRequested && !floorGranted && !floorDenied && now - floorReqAt > 3000 && now >= nextStartAttemptAt) {
    if (sendPtt("start", currentStartId)) floorReqAt = now;
    nextStartAttemptAt = now + 334;
  }
  const bool streaming = want && startAccepted && floorGranted && currentStartId != 0 && !floorDenied;
  if (streaming && !txActive.load()) { txRing.flushConsumer(); txActive.store(true); }
  else if (!streaming) txActive.store(false);
}
static void pumpTxAudio() {
  // Final safety interlock: a released PTT can never send buffered microphone audio.
  // Final raw-GPIO interlock: a released switch can never put another frame on the wire.
  if (txStopPressed || !pttRawPressed || !pttPressed || !floorGranted || floorDenied) txActive.store(false);
  if (!txActive.load()) { if (txRing.size()) txRing.flushConsumer(); return; }
  uint32_t avail = txRing.size();
  while (avail > TX_MAX_BACKLOG_FRAMES * FRAME_SAMPLES) {         // network stalled: keep latency bounded
    int16_t dump; for (uint16_t i = 0; i < FRAME_SAMPLES; ++i) txRing.pop(dump);
    avail -= FRAME_SAMPLES; ++statTxDrops;
  }
  while (avail >= FRAME_SAMPLES && wsConnected && registered) {
    memcpy(txFrame, "LWA1", 4);
    txFrame[4] = txSeq & 0xff; txFrame[5] = (txSeq >> 8) & 0xff; txFrame[6] = (txSeq >> 16) & 0xff; txFrame[7] = (txSeq >> 24) & 0xff;
    txFrame[8] = FRAME_SAMPLES & 0xff; txFrame[9] = FRAME_SAMPLES >> 8;
    txFrame[10] = SAMPLE_RATE & 0xff; txFrame[11] = SAMPLE_RATE >> 8;
    for (uint16_t i = 0; i < FRAME_SAMPLES; ++i) {
      int16_t s = 0; txRing.pop(s);
      txFrame[HEADER_BYTES + i * 2] = (uint16_t)s & 0xff;
      txFrame[HEADER_BYTES + i * 2 + 1] = ((uint16_t)s >> 8) & 0xff;
    }
    avail -= FRAME_SAMPLES;
    if (ws.sendBIN(txFrame, FRAME_BYTES)) { ++txSeq; ++statTxFrames; }
    else { ++statTxDrops; break; }
  }
}

void networkTask(void*) {
  esp_task_wdt_add(NULL);
  wsDownSince = millis();
  for (;;) {
    uint32_t now = millis();
    maintainWifi(now);
    if (WiFi.status() == WL_CONNECTED) {
      if (replacementBackoffUntil != 0 && (int32_t)(now - replacementBackoffUntil) < 0) {
        // Avoid reconnecting during duplicate-ID backoff while keeping this task alive.
        txActive.store(false);
      } else {
        replacementBackoffUntil = 0;
        maintainWebSocket(now);
        ws.loop();                         // may block several seconds during a TLS handshake; audio ISR keeps running
        pumpPtt(millis());
        pumpTxAudio();
      }
    }
    esp_task_wdt_reset();
    vTaskDelay(pdMS_TO_TICKS(1));
  }
}

// ------------------------------------------------------------------ setup / loop (UI only)
static void validateConfig() {
  if (DEVICE_TOKEN == nullptr || DEVICE_TOKEN[0] == 0 || strcmp(DEVICE_TOKEN, "SET_LOCAL_DEVICE_TOKEN") == 0) { LOGLN("[CONFIG] DEVICE_TOKEN is missing."); configError = true; }
  if (strstr(WS_HOST, "YOUR-SERVICE") != nullptr) { LOGLN("[CONFIG] WS_HOST is still a placeholder."); configError = true; }
#if USE_TLS && TLS_VERIFY
  if (!rootCaConfigured()) { LOGLN("[CONFIG] TLS_VERIFY=1 but root_ca.h has no BEGIN CERTIFICATE."); configError = true; }
#endif
}

void setup() {
  Serial.begin(115200);
  logMutex = xSemaphoreCreateMutex();
  initDeviceId();
  LOGF("[IDENTITY] deviceId=%s room=%s\n", deviceId.c_str(), ROOM_ID);
  ++bootCount;
  LOGF("\n=== LINKWIN WSS PTT v2 === boot #%lu, reset reason: %s, previous restart: %s\n", (unsigned long)bootCount, resetReasonName(esp_reset_reason()), restartWhy[0] ? restartWhy : "-");
  restartWhy[0] = 0;
  validateConfig();

  pinMode(PIN_PTT, INPUT_PULLUP);
  pinMode(PIN_TX_STOP, INPUT_PULLUP);
  pinMode(PIN_RED, OUTPUT);
  pinMode(PIN_GREEN, OUTPUT);
  initMicAdc();
  dacWrite(PIN_DAC, 128);                // enables the DAC channel; the ISR then writes the register directly

  // Task watchdog: reboot automatically if the network task or the UI loop ever hangs.
  esp_task_wdt_config_t twdt = {};
  twdt.timeout_ms = TASK_WDT_MS; twdt.idle_core_mask = 0; twdt.trigger_panic = true;
  if (esp_task_wdt_reconfigure(&twdt) == ESP_ERR_INVALID_STATE) esp_task_wdt_init(&twdt);
  enableLoopWDT();

  WiFi.persistent(false);
  WiFi.mode(WIFI_STA);
  WiFi.setSleep(false);
  WiFi.setAutoReconnect(true);
  WiFi.onEvent([](arduino_event_id_t, arduino_event_info_t info) { lastWifiReason = info.wifi_sta_disconnected.reason; }, ARDUINO_EVENT_WIFI_STA_DISCONNECTED);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
  wifiAttemptAt = millis();

  xTaskCreatePinnedToCore(networkTask, "network", 20480, nullptr, 3, &networkTaskHandle, 0);
  xTaskCreatePinnedToCore(captureTask, "capture", 4096, nullptr, 4, &captureTaskHandle, 1);   // DMA reader; blocks while idle and runs only during granted PTT

  audioTimer = timerBegin(16000000);     // 16 MHz tick
  timerAttachInterrupt(audioTimer, &audioIsr);
  timerAlarm(audioTimer, 1000, true, 0); // 1000 ticks = 16 kHz
  LOGLN("[AUDIO] 16 kHz DAC timer started");
}

void loop() {
  static bool rawPressed = false, stablePressed = false, lastTxStop = false;
  static uint32_t changedAt = 0, lastStatus = 0;
  uint32_t now = millis();

  txStopPressed = digitalRead(PIN_TX_STOP) == LOW;
  // Local safety interlock: stop capture immediately; do not wait for the relay.
  if (txStopPressed) txActive.store(false, std::memory_order_relaxed);
  if (txStopPressed != lastTxStop) { LOGF("[BTN] TX STOP %s raw GPIO12=%d\n", txStopPressed ? "PRESSED" : "RELEASED", digitalRead(PIN_TX_STOP)); lastTxStop = txStopPressed; }
  bool r = digitalRead(PIN_PTT) == LOW;
  pttRawPressed = r;
  // Raw release is an immediate TX safety cut. Debouncing may delay the
  // state transition, but it must never delay stopping microphone capture.
  if (!r) txActive.store(false, std::memory_order_relaxed);
  if (r != rawPressed) { rawPressed = r; changedAt = now; }
  if (now - changedAt >= 25 && stablePressed != rawPressed) {          // 25 ms debounce
    stablePressed = rawPressed;
    pttPressed = stablePressed;
    if (!pttPressed) txActive.store(false, std::memory_order_relaxed);
    LOGF("[BTN] PTT %s raw GPIO13=%d\n", stablePressed ? "DOWN" : "UP", digitalRead(PIN_PTT));
    rxFlushEpoch.fetch_add(1);                                         // drop stale playback on every transition
  }

  // LEDs: green = online (slow blink: WiFi ok but relay down, fast blink: no WiFi); red = transmitting (fast blink: denied)
  bool wifiOk = WiFi.status() == WL_CONNECTED;
  bool green = (wsConnected && registered) ? true : (wifiOk ? ((now / 500) % 2) : ((now / 125) % 2));
  digitalWrite(PIN_GREEN, green ? HIGH : LOW);
  bool red = pttPressed && (floorDenied ? ((now / 125) % 2) : true);
  digitalWrite(PIN_RED, red ? HIGH : LOW);

  if (now - lastStatus >= 5000) {
    lastStatus = now;
    LOGF("[STATUS] up=%lus wifi=%d wss=%d reg=%d floor=%d ptt=%d txstop=%d denied=%d lastid=%lu stale=%lu tx=%lu rx=%lu gaps=%lu plc=%lu late=%lu rxdrop=%lu underrun=%lu txdrop=%lu capovr=%lu reconn=%lu hardrst=%lu RSSI=%ld heap=%lu maxblk=%lu\n",
      (unsigned long)(now / 1000), wifiOk, wsConnected, registered, floorGranted, pttPressed, txStopPressed, floorDenied,
      (unsigned long)lastFloorReplyId, (unsigned long)staleFloorReplyCount,
      (unsigned long)statTxFrames, (unsigned long)statRxFrames, (unsigned long)statRxGaps, (unsigned long)statPlc, (unsigned long)statRxLate,
      (unsigned long)statRxDrops, (unsigned long)isrUnderruns, (unsigned long)statTxDrops, (unsigned long)statCapOverruns,
      (unsigned long)statReconnects, (unsigned long)statHardResets, wifiOk ? (long)WiFi.RSSI() : 0L,
      (unsigned long)ESP.getFreeHeap(), (unsigned long)ESP.getMaxAllocHeap());
  }
  vTaskDelay(pdMS_TO_TICKS(10));        // yield: loop() must not hog the core that runs the audio tasks
}
