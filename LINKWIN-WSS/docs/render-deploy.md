# Deploy LINKWIN relay to Render (step by step)

## 1. Prepare the repository

1. Extract this ZIP.
2. Create a GitHub repository named `linkwin-wss-relay` (private is recommended).
3. Upload the contents of this project so `server/`, `firmware/`, and `docs/` are at the repository root.
4. Commit and push.

## 2. Create the Render web service

1. Sign in at https://dashboard.render.com/.
2. Select **New +** -> **Web Service**.
3. Connect your Git provider and select the repository.
4. Configure:
   - Name: `linkwin-wss-relay`
   - Language/runtime: Node
   - Branch: `main` (or your branch)
   - Root Directory: `server`
   - Build Command: `npm install`
   - Start Command: `npm start`
   - Instance Type: **Free** for initial testing
5. Under Advanced / Environment Variables add:
   - Key: `DEVICE_TOKEN`
   - Value: a unique random secret of at least 32 characters. Generate one with PowerShell:
     ```powershell
     [Convert]::ToBase64String((1..48 | ForEach-Object { Get-Random -Maximum 256 }))
     ```
     Save it securely. Do not put it in a public repository.
6. Health Check Path: `/health` if the dashboard exposes this field.
7. Create Web Service and wait for **Live**. The repository also includes a root-level `render.yaml` Blueprint if you prefer Render Blueprint deployment.

## 3. Verify HTTP health

Open:

`https://YOUR-SERVICE.onrender.com/health`

Expected response resembles:

```json
{"ok":true,"service":"linkwin-wss-relay","uptimeSeconds":12,"connectedDevices":0,"activeRooms":0,"timestamp":"..."}
```

Also test `/`. Both should return HTTP 200 JSON.

## 4. WebSocket endpoint

The firmware will connect to:

`wss://YOUR-SERVICE.onrender.com/ws`

Render terminates public TLS and routes WebSocket upgrades to the same HTTP service port. The Node process listens on `process.env.PORT` and `0.0.0.0`.

## 5. Render Free behavior

- Free web services spin down after 15 minutes without inbound HTTP requests or inbound WebSocket messages.
- Incoming WebSocket messages count as activity. The firmware sends an application heartbeat every 10 seconds while connected.
- The service may still restart or be interrupted. Firmware reconnect logic is required.
- Free services have monthly instance-hour and outbound-bandwidth allowances. Check the Render dashboard usage page.
- A cron ping is optional while radios are actively sending heartbeats. It is useful to warm the service during periods when no radios are connected, but it consumes free instance hours while keeping the service awake.

Do not treat the free tier as a production SLA.
