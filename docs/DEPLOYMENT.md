# Free demo deployment

NotifyHub is a single static binary / tiny Docker image, so any free
container host works. No paid service is required.

## Option A — Render (free web service, Docker)

1. Push this repo to GitHub (done: `xSAMRATx/notifyhub`).
2. Render → New → Web Service → connect the repo → runtime **Docker**.
3. Environment variables:
   - `API_KEYS` = `demo:<long-random-key>`
   - `JWT_SECRET` = `<long-random-secret>`
   - (optional) `DATABASE_URL` from a free Neon Postgres — recommended,
     because Render's free disk is ephemeral and the file store resets.
4. Deploy. Check `https://<your-service>.onrender.com/healthz`.
5. Optional CD: copy `docs/github-actions/*.yml` to `.github/workflows/`,
   add the Render deploy-hook URL as the `RENDER_DEPLOY_HOOK` secret.

## Option B — any VPS / home server

```sh
docker compose up -d --build          # file store + in-process queue
docker compose --profile full up -d   # + Postgres + Redis (uncomment env first)
```

## Notes

- Free tiers sleep when idle; the first request after sleep is slow, and
  queued notifications simply deliver when the service wakes (the poller
  re-enqueues due pending rows — nothing is lost with Postgres).
- Rotate `API_KEYS` / `JWT_SECRET` if they ever leak; keys are only stored
  hashed in memory, never in the database.
