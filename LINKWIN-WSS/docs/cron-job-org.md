# Optional Render keep-warm ping using cron-job.org

## Important: what this does

A cron ping sends a normal HTTP GET request to Render's health endpoint. It can reduce cold starts while no radios are connected. It does not guarantee uptime, prevent Render maintenance/restarts, or replace device WebSocket heartbeats.

Render currently counts inbound HTTP requests and inbound WebSocket messages as activity. The radios' 10-second heartbeat should therefore keep an active radio session from idling out. A cron job is optional when radios are connected.

## Create the cron job

1. Deploy the Render service first.
2. Confirm this URL returns JSON with `ok: true`:
   `https://YOUR-SERVICE.onrender.com/health`
3. Open https://cron-job.org/ and create a free account or sign in.
4. Open **Cronjobs** and choose **Create cronjob** (wording may vary).
5. Set:
   - Title: `LINKWIN Render health ping`
   - URL: `https://YOUR-SERVICE.onrender.com/health`
   - Request method: `GET`
   - Schedule: every 10 minutes
   - Time zone: any; the interval is what matters
   - Enabled: yes
6. Save the cron job.
7. Use **Run now** / **Test** if available.
8. Open the cron job's execution history and confirm HTTP status `200`.
9. Open Render -> your service -> Logs and confirm a health request arrived (the current sample does not log each health request; use cron execution result as the main confirmation).

## Troubleshooting

- 404: check the path is exactly `/health`.
- 502/503 or timeout: open the Render health URL manually; a sleeping free service may need about a minute to wake.
- Cron reports TLS/connection error: copy the exact HTTPS URL from Render; do not use `http://`.
- Service still sleeps: verify the job is enabled and its execution history shows successful 200 responses.
- Do not ping more frequently than necessary. Every 10 minutes is sufficient for this optional warm-up task.

## Cost and limits

cron-job.org states its service is free and supports schedules as frequent as once per minute. Use a 10-minute interval for this project rather than unnecessary frequent requests.
