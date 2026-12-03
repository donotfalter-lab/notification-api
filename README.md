# notification-api

A multi-tenant notification API that sends email asynchronously.

Built with FastAPI, async SQLAlchemy (PostgreSQL), and Redis as a queue. A background
worker delivers email; Mailpit catches it locally. Metrics go to Prometheus and
Grafana, and load tests use k6. Everything runs with Docker Compose.

## Getting started

Requires Docker with Docker Compose.

1. Create your local config (once), then set a real `ADMIN_TOKEN` in `.env`:

   ```bash
   cp .env.example .env
   python3 -c "import secrets; print(secrets.token_urlsafe(32))"   # paste as ADMIN_TOKEN
   ```

   If you already have a `.env` from an earlier phase, compare it with
   `.env.example` and add any new variables (`REDIS_URL`, `ADMIN_TOKEN`,
   `SMTP_*`, `WORKER_*`, ...).

2. Build and start everything. Services: `postgres`, `redis`, `mailpit`, `api`
   (applies database migrations, then serves on port 8000 with auto-reload) and
   `worker` (sends the emails):

   ```bash
   docker compose up --build
   ```

   Re-run with `--build` whenever `Dockerfile` or `requirements.txt` changes.
   The worker doesn't auto-reload: after changing `worker/` code, run
   `docker compose restart worker`.

3. In a second terminal, load demo data: 5 tenants, 2,000 customers each (all
   `@example.com` addresses), and one API key per tenant. The keys are printed
   and saved to `loadtests/keys.json` (gitignored). Safe to re-run; existing keys
   are reused:

   ```bash
   docker compose exec api python -m scripts.seed
   ```

   (`python scripts/seed.py` works too.)

4. Try it. `/v1` endpoints need a tenant API key in the `X-API-Key` header and
   only ever return that tenant's data:

   ```bash
   curl localhost:8000/health
   curl -H "X-API-Key: ntf_live_..." "localhost:8000/v1/customers?limit=5&offset=0"
   ```

   Interactive API docs: http://localhost:8000/docs (use **Authorize** to set a key).

5. Send an email. The API saves it, queues it, and answers `202` right away; the
   worker delivers it a moment later. Open **Mailpit at http://localhost:8025**
   to see it arrive:

   ```bash
   curl -X POST localhost:8000/v1/notifications \
     -H "X-API-Key: ntf_live_..." -H "Content-Type: application/json" \
     -H "Idempotency-Key: order-1234-shipped" \
     -d '{"customer_id": "<id from /v1/customers>", "subject": "Your order shipped", "body": "It is on the way."}'
   ```

## Notifications

| Method | Path | What it does |
| --- | --- | --- |
| POST | `/v1/notifications` | Queue one email: `{customer_id, subject, body}`. Returns `202 {id, status}`. |
| POST | `/v1/notifications/batch` | Queue up to 100: `{"notifications": [...]}`. All-or-nothing. |
| GET | `/v1/notifications/{id}` | Status (`queued`, `sent`, `failed`), attempts, last error. |

- **Idempotency:** send an `Idempotency-Key` header and repeating the request
  (same key, same tenant) returns the original notification instead of creating
  a duplicate. The repeat response carries `Idempotent-Replayed: true`. Keys are per
  tenant, so two tenants can use the same key.
- **Batch idempotency:** the batch endpoint takes `Idempotency-Key` too. A repeat
  returns the same notification ids in the same order, each with its current status,
  and creates nothing, queues nothing and uses no quota. Two identical requests at
  the same moment create one batch: the second waits briefly for the first and gets
  its result. Also:
  - the same key with a different body: `422`;
  - the first request still working (for example behind a `504`): `409` with
    `Retry-After`. Retry with the same key;
  - a first request that failed (unknown customer, `429`, `503`) doesn't use up
    the key.

  Batch keys and single-send keys are separate: the same key can be used once for
  each. Settings: `BATCH_IDEMPOTENCY_WAIT_SECONDS`, `BATCH_IDEMPOTENCY_STALE_SECONDS`.
- The customer must belong to your tenant, otherwise `422 Customer not found`.
- If Redis is down, the API answers `503` and saves nothing, so retrying is safe.
- **Backpressure:** if a tenant already has more than `TENANT_MAX_QUEUE` (default
  20,000) emails waiting, its new sends get `503` with `Retry-After`. Only that
  tenant is affected.

## Rate limits and quotas

Every `/v1` request is limited per tenant, based on the tenant's plan. Change
the numbers in `.env` (`RATE_LIMIT_*`, `DAILY_EMAIL_QUOTA_*`).

| Plan | Requests | Burst | Emails per day |
| --- | --- | --- | --- |
| free | 10/s | 20 | 5,000 |
| pro | 100/s | 200 | 100,000 |

- **Token bucket:** each request spends a token. The bucket holds up to *burst*
  tokens and refills at *requests/s*. Check and spend happen in one Lua script in
  Redis, so the limit holds across any number of API containers.
- **Headers on every `/v1` response:** `X-RateLimit-Limit` (bucket size),
  `X-RateLimit-Remaining` (tokens left), `X-RateLimit-Reset` (seconds until the
  bucket is full again).
- **Over the limit:** `429 {"error": "...", "retry_after_seconds": 0.1}` plus a
  `Retry-After` header (whole seconds).
- **Daily email quota:** counts emails, not requests (a batch of 50 uses 50) and
  resets at midnight UTC. A batch that doesn't fit is rejected whole. Repeated
  `Idempotency-Key` requests and rejected requests don't use quota.
- **If Redis is down,** limits are not enforced (fail open) and the API logs a
  warning, so an outage of the limiter doesn't take the API down with it.

## The email worker

`worker/` runs as its own container (same image, `python -m worker.main`):

- **Per-tenant queues, fair scheduling:** each tenant has its own queue
  (`queue:tenant:{id}`). Workers take one job from each active tenant in turn
  (round robin), so a tenant with 50,000 queued jobs can't delay a tenant with 1.
- **Bulkhead:** no tenant has more than `TENANT_MAX_INFLIGHT` (default 5) jobs in
  flight at once, across all workers, so one tenant can't occupy every worker.
- **Reliable queue:** a claimed job sits in the worker's processing list until it
  is finished. If a worker crashes, its heartbeat expires (30s) and another worker
  puts its jobs back at the front of their tenants' queues.
- **Concurrency:** up to `WORKER_CONCURRENCY` (default 20) sends at once, but never
  more than `WORKER_DB_POOL_SIZE`: each running job holds a database connection.
- **Cheap per email:** each worker keeps its SMTP connections open and reuses them,
  builds messages with the lightweight compat32 email policy, and uses two prebuilt
  SQL statements per job (lock and load, then record the result). About 6 ms of
  CPU per email, down from about 9 ms. Measure it yourself with
  `scripts/profile_worker.py` (see its docstring).
- **Retries:** a failed send is retried after 1s, 2s, 4s, 8s (`WORKER_RETRY_BASE_SECONDS`,
  with jitter) using a Redis sorted set. After `WORKER_MAX_ATTEMPTS` (5) the
  notification is marked `failed` and moved to the dead-letter list.
- **Fake provider:** `SMTP_DELAY_MS` adds random latency and `SMTP_FAIL_RATE`
  (default 2%) fails sends on purpose, so you can watch retries in the logs.
- **Graceful shutdown:** on `docker compose stop worker` it stops taking jobs and
  finishes the ones in flight first.
- **Delivery is at-least-once:** if a worker dies between sending and recording
  the send, that email is sent again after recovery.

```bash
docker compose logs -f worker              # picked up / sent / retry / failed lines
WORKER_REPLICAS=3 docker compose up -d     # more workers share the same queue
```

## Admin endpoints

Protected by `Authorization: Bearer $ADMIN_TOKEN`:

| Method | Path | What it does |
| --- | --- | --- |
| POST | `/admin/tenants` | Create a tenant: `{"name": "...", "plan": "free" \| "pro"}` |
| POST | `/admin/tenants/{id}/api-keys` | Create a key. The raw key is in the response **once only**; only its hash is stored. |
| POST | `/admin/api-keys/{id}/revoke` | Revoke a key. It stops working immediately. |
| GET | `/admin/queue/stats` | Counts: `queued`, `processing`, `delayed`, `dead_letter`, `workers`, plus `tenants`: queued and in-flight per tenant. |
| POST | `/admin/dead-letter/replay` | Put every dead-lettered notification back on the queue with fresh attempts. |
| GET | `/admin/stats/delivery?minutes=5` | Per tenant: count, and p50/p95/p99 of delivery latency (`sent_at - created_at`) for notifications created in the last N minutes (or `?since=<ISO time>`). |

```bash
curl -X POST localhost:8000/admin/tenants \
  -H "Authorization: Bearer $ADMIN_TOKEN" -H "Content-Type: application/json" \
  -d '{"name": "wayne", "plan": "pro"}'
```

## Load testing (k6)

k6 runs as a compose service (profile `loadtest`, so `docker compose up` doesn't
start it). Scripts live in `loadtests/` and read API keys and customer ids from
`loadtests/keys.json`, written by the seed.

Set `LOADTEST_MODE=true` in `.env` first: it raises every daily email quota to
10 million, so the test measures the queue rather than hitting the quota.
Rate limits still apply. Turn it back off afterwards.

```bash
docker compose up -d --force-recreate api                    # pick up LOADTEST_MODE
docker compose exec api python -m scripts.seed               # keys + customer ids
docker compose run --rm k6 run /loadtests/noisy_neighbor.js  # 3 minutes + drain
```

**Noisy neighbor** (`noisy_neighbor.js`): acme sends batches of 100 at 5/s
(500 emails/s) while initech, umbrella and hooli each send 2 single emails/s.
When the load stops it waits for the queue to drain, then prints delivery
latency per tenant from `/admin/stats/delivery`. Options: `-e NOISY=off`
(baseline without acme), `-e DURATION=30s`, `-e DRAIN_TIMEOUT=600`.

### Test suite

```bash
make smoke     # also: load, stress, spike, soak, noisy
TIME_SCALE=0.1 make load   # same shape, 10x shorter (not for noisy)
make dev       # back to the normal dev setup
```

Each target starts the stack with `docker-compose.loadtest.yml` (4 uvicorn
processes without reload, 6 workers, `LOADTEST_MODE=true`) and runs one script.
Change the sizes with `API_PROCESSES` and `WORKER_REPLICAS`, for example
`WORKER_REPLICAS=8 make load` (lower `WORKER_DB_POOL_SIZE` to stay in the
connection budget).
It waits for the queue to drain first (`DRAIN_TIMEOUT`, default 900 s), then empties
the `notifications` table and Mailpit (`make reset-data`; tenants, customers and API
keys are kept, so `keys.json` stays valid). A big table makes the API measurably
slower, so results are only comparable from the same starting point.
`KEEP_DATA=1 make load` skips the reset. Seed first if `loadtests/keys.json` doesn't
exist.

| Script | Shape | Length |
| --- | --- | --- |
| `smoke.js` | 2 users | 30 s |
| `load.js` | ramp to 100 users over 2 min, hold 5 min, ramp down | 8 min |
| `stress.js` | 100, 200, 400, 800 users (1 min step up + 2 min hold each) | 13 min |
| `spike.js` | 10 users, jump to 500 for 1 min, back to 10 | 4.5 min |
| `soak.js` | 50 users | 32 min |

- **Users:** each picks one tenant (acme 30%, globex 30%, the free tenants share
  40%) and repeats: 70% send one email, 20% send a batch of 10 to 50, 10% check
  one sent earlier, with 0.5 to 2 seconds between actions.
- **Pass/fail:** p95 < 200 ms, p99 < 500 ms, failed requests < 1%, checks > 99%.
- **429 is not a failure** but is tracked as `rate_limited`. Rejected requests are
  fast, so when many are limited look at `accepted_duration`, not only
  `http_req_duration`.
- **503 with `Retry-After` is not a failure either** (backpressure: the tenant's
  queue is full, or no database connection came free in time). It is tracked as
  `backpressure`. A 503 without `Retry-After` fails its check.
- Results are split by `endpoint` and `tenant`. Those lines always show a check
  mark: they are there for the breakdown, not as pass/fail criteria.

### Noisy neighbor results

Delivery latency (`sent_at - created_at`) for the quiet tenants:

| Quiet tenants | p50 | p95 |
| --- | --- | --- |
| Baseline (no acme) | 47 to 50 ms | 73 to 75 ms |
| Before the fix (acme flooding) | 159 to 163 s | 315 to 320 s |
| After the fix (acme flooding) | 55 to 57 ms | 81 to 99 ms |

"The fix" is per-tenant queues with round-robin scheduling, a per-tenant
in-flight cap, and backpressure (see [The email worker](#the-email-worker)).

## Connection limits and timeouts

- **Database connections** are capped per process (`DB_POOL_SIZE`,
  `WORKER_DB_POOL_SIZE`). When all are busy, requests wait up to
  `DB_POOL_TIMEOUT_SECONDS`, then get `503` with `Retry-After`. The API and every
  worker refuse to start unless
  `API_PROCESSES * DB_POOL_SIZE + WORKER_REPLICAS * WORKER_DB_POOL_SIZE` is at most
  `DB_CONNECTION_BUDGET` (84). Docker Compose passes the real process counts in, so
  scale with `WORKER_REPLICAS`, not `--scale`.
- **Request timeout:** `504` after `REQUEST_TIMEOUT_SECONDS` (`/admin`:
  `ADMIN_REQUEST_TIMEOUT_SECONDS`). The work isn't cancelled, so a timed-out send may
  still be accepted; retry it with the same `Idempotency-Key`. Database statements
  stop after `DB_STATEMENT_TIMEOUT_SECONDS`.

## Observability

`docker compose up` (and every `make` target) also starts Prometheus, Grafana and
the exporters. Config lives in `observability/`.

| Where | What |
| --- | --- |
| http://localhost:3000 | Grafana, user `admin`, password `GRAFANA_ADMIN_PASSWORD` from `.env`. The **Notification API** dashboard loads by itself. |
| http://localhost:9090 | Prometheus: *Status → Targets* (everything scraped every 5 s), *Alerts* |
| http://localhost:8000/metrics | The API's metrics (all uvicorn processes added up) |

**Dashboard rows:** Infra (CPU and memory per container, Postgres connections and
transactions/s, Redis memory, next to emails delivered/s), API (requests/s by route,
5xx, p50/p95/p99 with k6's numbers dashed on top), Tenants, Queue, Delivery, k6.

**Metrics:**

- API (`app/metrics.py`): `http_requests_total{route, method, status, tenant}`,
  `http_request_duration_seconds{route}`, `rate_limited_total{tenant}`,
  `backpressure_total{tenant}`. `route` is the route template
  (`/v1/notifications/{notification_id}`), never the raw path; unknown paths are
  `unmatched`. The uvicorn processes share a directory (`PROMETHEUS_MULTIPROC_DIR`,
  emptied at startup) and `/metrics` adds them up.
- Worker (`worker/metrics.py`, port `WORKER_METRICS_PORT`): `emails_sent_total{tenant,
  result}` (sent, retry, failed), `email_retries_total`,
  `email_delivery_latency_seconds{tenant}`, `job_duration_seconds`, and the queue
  gauges `queue_depth{tenant}`, `inflight_jobs{tenant}`, `queue_delayed`,
  `dead_letter_depth`. Every worker reports the same queue gauges, so query them with
  `max`, not `sum`. Prometheus finds every replica through Docker's DNS.
- Redis (`redis_exporter`), Postgres (`postgres_exporter`, one database connection,
  counted by `DB_EXPORTER_CONNECTIONS`), containers (`cadvisor`).
- k6: every `make` test also streams its results to Prometheus
  (`-o experimental-prometheus-rw`, p95, p99 and avg), tagged `testid=<target>`.

**Per-container CPU on this Docker setup:** Docker here uses the containerd image
store, which cAdvisor can't read through the Docker socket. So cAdvisor runs without
it and measures each container's cgroup, and `container_labels`
(`observability/container_labels.py`, reads the Docker socket read-only) maps each
cgroup id to its compose service. Queries join the two:

```
sum by (service) (
  rate(container_cpu_usage_seconds_total{cpu="total"}[1m])
  * on (id) group_left (service) container_service_info)
```

**Alerts** (`observability/alerts.yml`, shown at http://localhost:9090/alerts; no
Alertmanager, so nothing is sent): API p95 over 500 ms for 2 minutes, and the
dead-letter queue growing.

Dashboard edits made in Grafana are lost on restart: export the JSON into
`observability/grafana/dashboards/notification-api.json` to keep them.

## Running tests

```bash
docker compose exec api pytest
```

Database tests use a separate `<POSTGRES_DB>_test` database (created automatically)
and are skipped if Postgres isn't reachable.

## Stopping

```bash
docker compose down        # stop containers, keep data
docker compose down -v     # stop and delete the database volume
```






## Bugs Found Through Load Testing

Load testing with k6 surfaced real problems. Each one was measured, fixed, and re-measured. Full details: [docs/Bug_Log.md](docs/Bug_Log.md).

| Problem | Fix | Before | After |
| --- | --- | --- | --- |
| One tenant's flood delayed everyone's email (noisy neighbor) | Per-tenant queues, round-robin scheduling, per-tenant in-flight cap, backpressure | Quiet tenants' p95 delivery: 320 s | 81 to 105 ms |
| Postgres ran out of connections under stress | Capped connection pools under Postgres's limit, with a short wait and 503 instead of failing | 1,071 500 errors | 0 |
| Workers maxed out at 100% CPU | Profiled with cProfile; reused SMTP connections, lighter message building, prebuilt SQL; scaled to 6 workers | 9.25 ms CPU per email, about 155 emails/s | 6.2 ms per email, about 265 emails/s |
| Requests could hang indefinitely | Request and database statement timeouts | Longest request 5 min 44 s (mostly a host pause) | 3.44 s |