# Render deployment

The repository root is the directory containing `render.yaml`, `server/`, `firmware/`, and `docs/`. In Render Web Service settings use:

- Root Directory: `server`
- Runtime: Node
- Node version: `20`
- Build command: `npm ci`
- Start command: `npm start`
- Health check: `/health`
- Plan: Free for initial testing

Add `DEVICE_TOKEN` manually in Render Dashboard → LINKWIN-WSS → Environment. Use a long random value and never commit it. The firmware must use the same value locally. The public endpoints are:

- HTTPS: `https://linkwin-wss-1.onrender.com/`, `/health`, `/metrics`
- WSS: `wss://linkwin-wss-1.onrender.com/ws`

After pushing a GitHub commit, open the Render service, select **Manual Deploy → Deploy latest commit**, then watch **Events** and **Logs**. Verify `/health` returns HTTP 200 and that logs show the process listening on Render's assigned `PORT`.

## Local verification

```powershell
cd server
npm ci
npm audit --audit-level=high
$env:DEVICE_TOKEN="local-test-token"
npm test
npm start
```

In another terminal request `http://localhost:10000/health`. Use the automated tests for authenticated WSS and PTT behavior.

## Free-tier limitations

The instance may sleep when idle, restart, and be subject to monthly instance-hour, bandwidth, and resource limits. Device heartbeats keep an active WebSocket session active, but do not provide an uptime guarantee. This single process is a stateless room bridge apart from connection membership; it forwards validated audio and PTT notices and does not own floor state. A restart disconnects all radios, which then reconnect automatically.
