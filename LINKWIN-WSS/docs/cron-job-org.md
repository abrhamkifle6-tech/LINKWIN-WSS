# Optional cron-job.org warm-up

Use a GET job for:

`https://linkwin-wss-1.onrender.com/health`

A 10-minute schedule can reduce cold starts while no radios are connected. Confirm the response is HTTP 200 with JSON containing `"ok": true`. Do not use this as an uptime guarantee: Render Free may restart or sleep the service and cron requests consume free instance-hour allowance. Radios should still send the application heartbeat every 10 seconds over their WSS connections.

1. Deploy the Render service and verify `/health` manually.
2. Create a cron-job.org job with method `GET`, the URL above, and a 10-minute interval.
3. Run it once and verify HTTP 200 in the execution history.
4. Inspect Render logs/events if it reports 502, timeout, or TLS errors; a sleeping service may take about a minute to wake.

Do not commit credentials to the repository or use `http://`; the endpoint is HTTPS.
