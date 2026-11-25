# Arduino IDE setup and firmware configuration

## 1. Board package

Use **esp32 by Espressif Systems** and select **ESP32 Dev Module**. The user's screenshot showed version 3.3.12. The sketch targets Arduino-ESP32 3.3.x.

Do not select `Arduino ESP32 Boards` / Arduino Nano ESP32 for the generic ESP32 DevKit V1.

## 2. Required library

Install from Arduino Library Manager:

- Search: `WebSockets`
- Author: Markus Sattler / Links2004
- Recommended version: 2.7.2
- Library source: https://github.com/Links2004/arduinoWebSockets

The code uses `WebSocketsClient`, `beginSslWithCA`, `setExtraHeaders`, `enableHeartbeat`, `sendBIN`, and `loop`.

## 3. Hardware wiring

| Part | Connection |
|---|---|
| MAX9814 VDD | ESP32 3V3 |
| MAX9814 GND | ESP32 GND |
| MAX9814 OUT | GPIO34 |
| PTT button contact 1 | GPIO13 |
| PTT button contact 2 | GND |
| DAC output | GPIO25 |
| Red LED | GPIO15 through suitable resistor |
| Green LED | GPIO27 through suitable resistor |

PAM8403:
- Connect its audio input to the DAC output through an appropriate AC-coupling / input circuit and common ground.
- Power the PAM8403 according to its module specification.
- Connect the speaker only to the PAM8403 speaker outputs (L+/L- or R+/R-). Do not connect a speaker directly to ESP32 GPIO25.
- PAM8403 outputs are bridge-tied; neither speaker terminal should be connected to ground.

## 4. Configure the sketch

Edit `LINKWIN_WSS_ESP32.ino`:

- `WIFI_SSID` and `WIFI_PASSWORD`
- `WS_HOST`: host only, e.g. `my-linkwin.onrender.com` (no `https://`)
- `DEVICE_TOKEN`: exactly the Render `DEVICE_TOKEN`
- `DEVICE_ID`: unique per radio, e.g. `radio-a`, `radio-b`
- `ROOM_ID`: same room for radios that should talk together

Each device must have a unique ID. The current prototype uses one shared token for all devices.

## 5. TLS root CA setup (required)

The code deliberately requires a CA certificate and does not use insecure TLS.

After deploying Render, obtain the TLS certificate chain for your actual hostname. On Windows, install/use OpenSSL (for example through Git for Windows if it includes `openssl.exe`) and run:

```powershell
openssl s_client -showcerts -connect YOUR-SERVICE.onrender.com:443 -servername YOUR-SERVICE.onrender.com
```

Inspect the certificate chain. Identify the trusted root CA that issued the Render hostname certificate. Obtain the official PEM certificate for that root from the CA's official website. Paste the full PEM including:

`-----BEGIN CERTIFICATE-----`
and
`-----END CERTIFICATE-----`

into `ROOT_CA_PEM` in `root_ca.h`, replacing `PASTE_TRUSTED_ROOT_CA_PEM_HERE`.

Do not blindly paste the leaf/server certificate as the root. Do not use `setInsecure()`. If the chain is unclear, share the `openssl s_client` output (remove no certificate data, but never share private keys) so the correct root can be identified.

## 6. Upload

1. Select Tools -> Board -> ESP32 Arduino -> ESP32 Dev Module.
2. Select the correct COM port.
3. Set upload speed to 115200 initially.
4. Open the sketch and upload.
5. Open Serial Monitor at 115200 baud.
6. Look for Wi-Fi connected, WSS connected, `[AUTH] Device registered`.
7. Hold PTT (GPIO13 to GND). Wait for `[PTT] Floor granted`.
8. Speak. A second registered device in the same room should hear the audio.

## 7. Initial test sequence

1. Test one radio joining Wi-Fi and WSS.
2. Test two radios registered in the same room.
3. Press PTT on radio A and verify radio B receives audio.
4. Press PTT on radio B while A holds the floor; B should report channel busy.
5. Release A and verify B can acquire the floor.
6. Test Wi-Fi interruption and reconnection.
7. Measure audio quality and latency.

## 8. Known prototype limitations

- Classic ESP32 internal DAC is 8-bit; output is lower fidelity than external I2S audio.
- ADC sampling and playback are currently performed in the Arduino loop; the project should be load-tested before claiming production quality.
- The ring buffer is a basic single-producer/single-consumer arrangement; use a FreeRTOS queue or critical-section-protected ring for production.
- The current `playbackOneSample()` is intentionally simple and may sound choppy under TLS/network load. Dedicated audio tasks and hardware timer/I2S external codec are recommended if tests reveal jitter.
- Current server uses one shared bearer token; replace with per-device credentials before broader deployment.
