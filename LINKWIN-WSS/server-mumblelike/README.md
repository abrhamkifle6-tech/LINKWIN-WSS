# LINKWIN Mumble-like PCM relay

This is a Render-ready, Mumble-like voice relay for the LINKWIN ESP32 radios. It is not the Mumble protocol and does not require Opus on the ESP32.

It provides:

- Authenticated WebSocket radio connections.
- Room/channel isolation.
- One-radio-at-a-time PTT floor arbitration.
- 8 kHz PCM16 `LWA1` binary audio forwarding.
- Request-correlated floor replies where available.
- Heartbeat resynchronization with current holder information.
- Floor release on PTT stop, disconnect, audio timeout, or maximum talk time.
- Live JSON state at `/state` and health metrics at `/health`.
- Browser dashboard at `/`.

## Render

Set the Render service root directory to `server-mumblelike`.

- Build command: `npm ci`
- Start command: `npm start`
- Health check: `/health`
- Environment variable: `DEVICE_TOKEN`

The existing legacy `server/` directory is not modified by this variant.
