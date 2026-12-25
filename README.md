# NotifyHub — Go Notification Microservice

One REST API to send **webhook / email / SMS** notifications from any app
(Laravel, Node, …). NotifyHub queues each notification, delivers it with a
worker pool, retries failures with exponential backoff, and keeps a full
attempt history — so your main app never blocks on a slow mail/webhook call.

Built by [MD. Abdul Aziz Samrat](https://github.com/xSAMRATx) as a personal
project to practise production Go: clean architecture, stdlib-first, tiny
dependency surface, everything runnable for free.

## Features

- **REST API** — create/list/get/cancel/retry notifications, templates with
  `{{variables}}`, stats, OpenAPI 3.1 served at `/openapi.yaml`
- **Queue + workers** — in-process queue by default, Redis when `REDIS_URL`
  is set; a due-poller makes delivery at-least-once (scheduled sends and
  retries survive restarts)
- **Retries & dead-letter** — exponential backoff, per-notification
  `max_attempts`, failed notifications inspectable and retryable via API
  (a manual retry starts a fresh attempt history)
- **Idempotency** — `Idempotency-Key` header: safe client retries, no doubles
  (scoped per caller, so two apps can safely reuse the same key value)
- **Auth** — API keys (SHA-256 hashed, constant-time compare) and short-lived
  JWT (HS256) exchanged from an API key; each key only sees its own
  notifications/templates, and removing a key revokes its JWTs
- **Rate limiting** — per-caller token bucket, `429` + `Retry-After`
- **Signed webhooks** — optional per-notification `webhook_secret` adds an
  `X-NotifyHub-Signature: sha256=…` HMAC header; redirects are not followed
  and loopback/private targets are blocked by default (SSRF guard —
  `WEBHOOK_ALLOW_PRIVATE=true` for local receivers)
- **Storage** — file-backed store by default (zero setup); Postgres
  (`DATABASE_URL`) with atomic claim for multi-instance scale-out
- **Observability** — `/healthz`, `/readyz`, Prometheus `/metrics`,
  structured JSON logs (`log/slog`), request IDs, graceful shutdown
- **Channels** — webhook (real HTTP), email (real SMTP when configured — STARTTLS, or implicit TLS on port 465,
  otherwise logged), SMS (log/demo channel — real SMS needs a paid provider,
  the sender interface is where one plugs in)

## Quick start

```sh
export API_KEYS="my-app:dev-key-123"
export JWT_SECRET="dev-jwt-secret"
go run ./cmd/notifyhub
# listening on :8080
```

Send a notification:

```sh
curl -X POST localhost:8080/api/v1/notifications \
  -H "X-API-Key: dev-key-123" \
  -H "Idempotency-Key: welcome-user-42" \
  -H "Content-Type: application/json" \
  -d '{"channel":"email","recipient":"user@example.com",
       "subject":"Welcome {{name}}","body":"Hi {{name}}, welcome aboard!",
       "variables":{"name":"Aziz"}}'
# 202 Accepted -> {"id":"ntf_...","status":"pending",...}
```

Check delivery, stats, metrics:

```sh
curl localhost:8080/api/v1/notifications -H "X-API-Key: dev-key-123"
curl localhost:8080/api/v1/stats         -H "X-API-Key: dev-key-123"
curl localhost:8080/metrics
curl localhost:8080/openapi.yaml
```

Exchange the API key for a JWT:

```sh
curl -X POST localhost:8080/api/v1/auth/token -H "X-API-Key: dev-key-123"
```

## Docker

```sh
docker build -t notifyhub .
docker run -p 8080:8080 -e API_KEYS="my-app:dev-key-123" -e JWT_SECRET="dev-jwt-secret" notifyhub

# or with Postgres + Redis:
docker compose --profile full up --build
```

## Configuration (environment)

| Variable | Default | Meaning |
|---|---|---|
| `PORT` / `ADDR` | `8080` / `:8080` | Listen address |
| `API_KEYS` | — (required) | `name:key,name2:key2` |
| `JWT_SECRET` | — | Enables JWT issuing |
| `JWT_TTL_MINUTES` | `60` | Token lifetime |
| `DATA_FILE` | `data/notifyhub.json` | File store path (empty = in-memory) |
| `DATABASE_URL` | — | Postgres DSN; switches store to Postgres |
| `REDIS_URL` | — | Redis URL; switches queue to Redis |
| `WORKER_COUNT` | `4` | Delivery workers |
| `RATE_LIMIT_RPM` | `600` | Requests/min per caller (`0` disables) |
| `WEBHOOK_TIMEOUT_SECONDS` | `10` | Webhook HTTP timeout |
| `WEBHOOK_ALLOW_PRIVATE` | `false` | Allow webhooks to loopback/private addresses (local dev) |
| `SMTP_HOST/PORT/USERNAME/PASSWORD/FROM` | — | Real email delivery |

See `.env.example`. Never commit real keys.

## Architecture

```
cmd/notifyhub        wiring + graceful shutdown
internal/config      env config (single source of truth)
internal/model       domain types, enums, validation, template rendering
internal/store       repository interface: file/memory + Postgres adapters
internal/queue       queue interface: in-process + Redis adapters
internal/auth        API keys + JWT (stdlib HS256)
internal/sender      webhook (HMAC) / email (SMTP) / SMS (demo log)
internal/worker      claim -> send -> retry/backoff -> dead-letter
internal/httpapi     routes, auth + rate-limit middleware, handlers
internal/metrics     Prometheus text exposition
internal/ratelimit   token bucket
api/openapi.yaml     OpenAPI 3.1 (embedded, served by the binary)
migrations/          Postgres schema (auto-applied with DATABASE_URL)
```

Key design choice: **the store is the source of truth, the queue is just a
wake-up signal.** A poller re-enqueues due pending rows every second, so a
lost queue message delays delivery but never loses a notification. Workers
`Claim` a row atomically (conditional UPDATE in Postgres), so many workers
or instances can run safely without double-sending. Rows stuck in
`processing` by a crashed worker are returned to `pending` by a stale
reaper (only after the longest possible send time, so live deliveries are
never stolen).

## Development

```sh
go test ./...        # unit + HTTP flow tests
go vet ./...
go build ./cmd/notifyhub
```

CI is prepared in `docs/github-actions/` — copy to `.github/workflows/` to
activate. Free-demo deployment notes: `docs/DEPLOYMENT.md`.

## License

MIT
