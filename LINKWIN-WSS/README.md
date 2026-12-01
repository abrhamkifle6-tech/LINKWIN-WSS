# LINKWIN WSS PTT

LINKWIN is a two-way, half-duplex Wi-Fi walkie-talkie prototype using classic ESP32 analog audio hardware, a Node.js WebSocket relay, and WSS over TCP 443.

Current hardware profile: MAX9814 microphone on GPIO34, ESP32 DAC GPIO25 to PAM8403, PTT GPIO13 active LOW, red LED GPIO15, green LED GPIO27. Audio is signed PCM16 mono at 8 kHz in 160-sample/20 ms frames. The deployed endpoints are https://linkwin-wss-1.onrender.com and wss://linkwin-wss-1.onrender.com/ws. Firmware credentials and the deployment CA are local configuration and must not be committed.

Start with [docs/README.md](docs/README.md), then [docs/render-deploy.md](docs/render-deploy.md), [docs/protocol.md](docs/protocol.md), and [docs/firmware-setup.md](docs/firmware-setup.md).

Never commit Wi-Fi credentials, `DEVICE_TOKEN`, private keys, or a real deployment-specific certificate if project policy treats it as secret. Render Free can sleep, restart, and impose monthly usage limits; this is not a production availability guarantee.
