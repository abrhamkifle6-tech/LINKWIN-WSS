# LINKWIN WSS PTT — Render + ESP32 DevKit V1

This is a first integrated prototype for the user's confirmed analog hardware:

- Classic ESP32 DevKit V1
- MAX9814 analog microphone on GPIO34
- ESP32 internal DAC GPIO25 -> PAM8403 line/audio input
- PTT button GPIO13 -> GND (active LOW)
- Emergency transmit-stop button GPIO12 -> GND (active LOW)
- Red LED GPIO15, green LED GPIO27 (each through a resistor)

Transport: WSS/TLS over TCP 443. Audio: 8 kHz, signed PCM16 mono, 160 samples per 20 ms frame.

## Important scope and limitations

1. The firmware targets Arduino-ESP32 3.3.x and the Links2004 `arduinoWebSockets` library 2.7.2. Compile against the exact installed board package before connecting hardware.
2. `root_ca.h` is deliberately a deployment-specific trust anchor placeholder. After the Render hostname exists, obtain the trusted root CA from its TLS chain and paste it there. The firmware refuses to start WSS while the placeholder remains. Do not disable TLS verification.
3. The classic ESP32 DAC is 8-bit. PCM16 is reduced to 8-bit for playback; this is a practical diagnostic path, not high-fidelity audio.
4. The server is a single-process, in-memory relay. It supports one active talker per room and forwards frames to other registered clients in that room. It is not horizontally scalable and has no persistent device database.
5. The sample uses one shared bearer token for the prototype. Before real deployment, issue unique per-device credentials, rotate/revoke them, add authorization policies and rate limits, and use end-to-end encryption if the relay must not access audio.
6. Render Free is for testing, not reliable production. It can restart, spin down, and has monthly bandwidth/instance-hour limits.
7. The analog ADC/DAC audio path is timing-sensitive. This first baseline captures 20 ms frames in the main loop and plays samples from a small ring buffer. Measure latency, clipping, and underruns on hardware; for production, move capture/playback to dedicated FreeRTOS tasks and use properly synchronized queues/ring buffers.

## Repository

- `server/`: Node.js HTTP + WebSocket relay
- `firmware/LINKWIN_WSS_ESP32/`: Arduino sketch and CA configuration header
- `docs/`: deployment and setup instructions

## Server local test

Requirements: Node.js 20+.

```bash
cd server
npm install
# PowerShell:
$env:DEVICE_TOKEN="replace-with-a-long-random-secret-at-least-32-characters"
npm start
```

Open `http://localhost:10000/health`. It should return JSON with `ok: true`.

The relay rejects WebSocket upgrades unless the `Authorization: Bearer <DEVICE_TOKEN>` header is present. The firmware sends this header.

## Deploy on Render

See `render-deploy.md`.

## Arduino setup

See `firmware-setup.md`.
