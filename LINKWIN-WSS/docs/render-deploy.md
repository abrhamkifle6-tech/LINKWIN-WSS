# Render deployment

The repository root is the directory containing `render.yaml`, `server/`, `firmware/`, and `docs/`. In Render Web Service settings use:

- Root Directory: `server`
- Runtime: Go
- Go version: `1.26`
- Build command: `go build -o linkwin-relay .`
- Start command: `./linkwin-relay`
- Health check: `/health`
- Plan: Free for initial testing

Add `DEVICE_TOKEN` manually in Render Dashboard → LINKWIN-WSS → Environment. Use a long random value and never commit it. The firmware must use the same value locally. The public endpoints are:

- HTTPS: `https://linkwin-wss-1.onrender.com/`, `/health`, `/metrics`
- WSS: `wss://linkwin-wss-1.onrender.com/ws`

After pushing a GitHub commit, open the Render service, select **Manual Deploy → Deploy latest commit**, then watch **Events** and **Logs**. Verify `/health` returns HTTP 200 and that logs show the process listening on Render's assigned `PORT`.

## Local verification

```powershell
cd server
go mod download
go test ./...
$env:DEVICE_TOKEN="local-test-token"
npm test
npm start
```

In another terminal request `http://localhost:10000/health`. Use the automated tests for authenticated WSS and PTT behavior.

## Free-tier limitations

The instance may sleep when idle, restart, and be subject to monthly instance-hour, bandwidth, and resource limits. Device heartbeats keep an active WebSocket session active, but do not provide an uptime guarantee. This single process keeps room/floor state only in memory; a restart disconnects all radios and clears state.
