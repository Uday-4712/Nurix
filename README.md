# Distributed Task Queue (Prototype)

Node.js + Express + SQLite job queue with per-tenant limits, idempotency, lease/ack/retry, DLQ, metrics, and a small dashboard.

## Run it
```bash
npm install
npm start   # http://localhost:3000
```

Submit:
```bash
curl -X POST http://localhost:3000/api/jobs \
  -H 'Content-Type: application/json' \
  -H 'x-tenant-id: demo-tenant' \
  -d '{ "payload": { "action": "sleep", "durationMs": 1500 }, "idempotencyKey": "abc-1" }'
```

## API
- `POST /api/jobs` — body: `{ payload, idempotencyKey?, maxAttempts? }` → `202 { id, status, traceId }`
- `GET /api/jobs/:id`
- `GET /api/jobs?status=...`
- `GET /api/dlq`
- `GET /api/metrics`
- `GET /healthz`

## Processing model
- Lease: set `running`, bump attempts, set `lease_expires_at` (3s default).
- Ack: mark `completed` with result.
- Retry: failures go back to `pending` until `max_attempts`; expired leases are reclaimed.
- DLQ: attempts >= max go to `dead_letter`; stale completions are ignored.

## Limits
- 10 submissions/min per tenant (in-memory).
- Max 5 running jobs per tenant; enforced at lease and on submit.

## Observability
- JSON logs for submit/lease/retry/DLQ/complete (with traceId).
- `/api/metrics` for counts (pending/running/completed/failed/DLQ/retries).

## Dashboard
- Served at `/`; polling every ~3s for jobs, DLQ, metrics.
- Tenant selector and quick submit panel.

## Notes
- Swap SQLite for Postgres/Redis to distribute workers; keep the lease/ack/retry pattern.
- For push updates, add SSE/WebSockets; polling keeps the prototype simple.

