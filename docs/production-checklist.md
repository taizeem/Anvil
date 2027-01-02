# Self-Hosting Production Checklist & Scaling Guide

Use this checklist when moving Anvil from [`DEMO.md`](../DEMO.md) to a production host. For step-by-step setup commands see [`DEPLOY.md`](../DEPLOY.md), and for backup, upgrade, and incident runbooks see [`OPERATIONS.md`](../OPERATIONS.md).

---

## Pre-Launch Checklist

### 1. Secrets & Rotation

- [ ] **Generate a unique `SECRET_KEY`:** Run `openssl rand -hex 32` and store it privately in `.env`. [`docker-compose.prod.yml`](../docker-compose.prod.yml) refuses to start if `SECRET_KEY` is unset.
- [ ] **Replace the default `POSTGRES_PASSWORD`:** Update it in all `docker-compose.yml` service definitions (`postgres`, `api`, `worker`, `migrate`) before creating the first volume, or run `ALTER USER anvil WITH PASSWORD '...';` against an existing volume.
- [ ] **Keep LLM provider keys on the worker only:** Store `ANTHROPIC_API_KEY`, `GOOGLE_API_KEY`, and `GROQ_API_KEY` in the worker environment (never in CI or frontend env). Always name the model explicitly in judge configs.
- [ ] **Schedule secret rotation:**
  - Rotate `SECRET_KEY` on a regular cadence or after any suspected compromise (rotating it invalidates existing `anvil_session` cookies, requiring users to sign in again).
  - Rotate `POSTGRES_PASSWORD` alongside a maintenance window so `api`, `worker`, and `migrate` update together.
  - Never commit `.env` files or paste `ak_...` keys into issues, logs, or screenshots.

### 2. TLS, Reverse Proxy & Network Exposure

- [ ] **Terminate TLS in front of Anvil:** Put Caddy, nginx, an ALB, or Cloudflare in front of port `3000` (dashboard) and port `8000` (API). Anvil does not bundle TLS.
- [ ] **Set `WEB_ORIGIN` to the HTTPS dashboard origin:** E.g. `WEB_ORIGIN=https://anvil.example.com`. This controls whether the `anvil_session` cookie sets the `Secure` flag.
- [ ] **Set `FORWARDED_ALLOW_IPS`:** Point it to your reverse proxy's IP or subnet (e.g. `172.18.0.0/16`). If unset behind a private proxy that sends `X-Forwarded-For`, Anvil skips per-IP login limiting and retains per-email limiting.
- [ ] **Restrict network ports:** Allow public inbound traffic only on TCP `80` and `443`. Block public access to `3000`, `8000`, `5432` (Postgres), and `6379` (Redis). The production overlay also removes published host ports for Postgres and Redis via `!reset []`.
- [ ] **Verify `WEB_API_BASE_URL` if split-host:** It is a **build-time** Next.js argument (default `http://api:8000` works for single-host Compose). Rebuild `web` with `--build-arg WEB_API_BASE_URL=...` if the API runs elsewhere.

### 3. API Key Scoping & Lifecycle

- [ ] **Apply least privilege:** Use the narrowest scope each caller needs (`ingest`, `read`, or `full`).
  - Application SDKs pushing traces should use **`ingest`**.
  - Read-only reporting or CI trace inspection should use **`read`**.
  - Reserve **`full`** for CI evaluation gates or automation that both writes and reads.
- [ ] **Set expiration dates:** Pass a future UTC `expires_at` when creating short-lived or CI keys.
- [ ] **Store keys safely at creation:** The full `ak_...` secret is returned once on creation and only its SHA-256 hash is stored in Postgres.
- [ ] **Audit and rotate regularly:** Review active keys per project via the dashboard or `GET /v1/projects/{project_id}/api-keys`. To rotate a key: create a replacement, update callers, verify traffic, then revoke the old key (`DELETE /v1/api-keys/{key_id}`).

### 4. Data Retention (`RETENTION_DAYS`)

- [ ] **Choose an explicit retention policy:** Leaving `RETENTION_DAYS` unset retains every trace forever by design.
- [ ] **Set `RETENTION_DAYS` for predictable disk usage:** For example, `RETENTION_DAYS=90`. The worker deletes expired traces once daily in small batches (`RETENTION_BATCH_SIZE=5000`, `RETENTION_BATCH_SLEEP_S=0.5`) to avoid long table locks.
- [ ] **Use per-project overrides where needed:** Adjust retention per project if certain workloads need longer or shorter history than the global default.
- [ ] **Verify datasets are unaffected:** Promoted dataset items store their own copies of input/output payloads, so evaluation datasets survive trace expiration.

### 5. Redis AOF Persistence & Stream Bounds

- [ ] **Keep AOF enabled:** `docker-compose.yml` starts Redis with `--appendonly yes` backed by the `redisdata` volume at `/data`. Verify the volume is mounted on durable storage.
- [ ] **Budget RAM for streams + AOF overhead:** Tune host memory so Redis never OOMs during ingest bursts. Key defaults:
  - `INGEST_HIGH_WATER`: `80000` (backpressure engages before trimming)
  - `INGEST_STREAM_MAXLEN`: `100000` (`ingest:traces` max length)
  - `feedback_stream_maxlen`: `100000`
  - `dlq_maxlen`: `10000`
  - `FEEDBACK_DEFERRED_MAX`: `50000`
- [ ] **Compact AOF before planned maintenance:** Run `docker compose exec redis redis-cli BGREWRITEAOF` before snapshotting `redisdata`. Losing Redis can drop accepted feedback, as well as traces, that the worker has not yet persisted.

### 6. Postgres Tuning & Backups

- [ ] **Size disk from ingest volume:** Budget roughly **80 MB per 50,000 traces with spans**, plus headroom for indexes, WAL, and temporary migration space.
- [ ] **Tune for your host RAM:** On a dedicated host, common starting points for Postgres 16 are:
  - `shared_buffers`: ~25% of RAM allocated to Postgres
  - `work_mem`: keep conservative (e.g. `4MB`–`16MB`) so concurrent queries do not exhaust RAM
  - `effective_cache_size`: ~50%–75% of available host RAM
  - `checkpoint_completion_target`: `0.9`
  - `max_wal_size`: increase (e.g. `2GB`–`4GB`) during high-ingest bursts to reduce checkpoint frequency
- [ ] **Monitor autovacuum & table bloat:** Watch the daily retention log output listing the largest tables so growth is caught early.
- [ ] **Automate backups and test restores:** Run scheduled `pg_dump -U anvil -Fc anvil` backups off-host and periodically execute the restore verification drill in [`OPERATIONS.md`](../OPERATIONS.md#backup-verification-drill). Migrations are forward-only; always back up before upgrading.

### 7. Monitoring & Prometheus Alerts

- [ ] **Enable the observability profile (or scrape externally):**
  ```bash
  docker compose --profile observability up -d --wait
  ```
  See [`docs/observability.md`](observability.md) for setup details.
- [ ] **Lock down Grafana:** By default, Grafana on port `3001` allows anonymous viewing. Put it behind your reverse proxy with authentication or disable anonymous access before exposing it.
- [ ] **Wire alerting to [`infra/observability/alerts.yml`](../infra/observability/alerts.yml):** Confirm your Alertmanager/on-call receiver catches all five built-in rules:
  | Alert | Severity | Condition | What it catches |
  | --- | --- | --- | --- |
  | `IngestStreamAboveHighWater` | critical | `anvil_stream_depth > 80000` for `2m` | Backpressure engaged; ingest outpacing persistence |
  | `IngestDLQNotEmpty` | warning | `anvil_dlq_depth > 0` for `1m` | Poison messages or failed persistence in `ingest:dlq` |
  | `IngestConsumerLagGrowing` | critical | `delta(anvil_consumer_lag[5m]) > 0 and anvil_consumer_lag > 1000` for `5m` | Stuck worker delivering without acking |
  | `WorkerTargetDown` | critical | `up{job="anvil-worker"} == 0` for `1m` | Dead or OOM-killed worker replica |
  | `ApiHighErrorRate` | critical | 5xx ratio `> 1%` for `5m` | API errors, DB/Redis outages, or unhandled exceptions |
- [ ] **Check external uptime probes:** Point your uptime monitor at `GET /healthz` (returns `200` when DB and Redis are reachable, `503` otherwise) and scrape `GET /metrics`.

---

## Worker Replica Sizing & Scaling Guide

Workers share the `persisters` Redis consumer group, process disjoint messages, and reclaim pending entries from a dead peer after `reclaim_idle_ms` (`60000` ms). One worker is a single point of failure; [`docker-compose.prod.yml`](../docker-compose.prod.yml) defaults to **2 replicas** (`2g` memory limit each).

| Workload tier | Host baseline | Worker replicas | Memory per worker | Notes |
| --- | --- | --- | --- | --- |
| **Small team / staging** | 2 vCPU / 4 GB | 2 | 1–2 GB | Matches `docker-compose.prod.yml` defaults; resilient to single-worker restart |
| **Growing production** | 4–8 vCPU / 8–16 GB | 3–4 | 2 GB | Scale via `--scale worker=4`; watch `anvil_persist_batch_seconds` and `anvil_consumer_lag` |
| **Heavy judged evals** | 8+ vCPU / 16+ GB | 4+ | 2–4 GB | If workers OOM during LLM judge runs, lower `EVAL_ITEM_CONCURRENCY` (default `5`) or raise memory limits |

### Scaling Commands

Scale worker replicas up or down without downtime:

```bash
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d --scale worker=4
```

Prometheus automatically discovers every replica under `job="anvil-worker"` on port `9101`.

### When to Scale vs. Tune

- **Rising `anvil_stream_depth` with healthy workers:** Increase worker replicas, or check Postgres write latency (`anvil_persist_batch_seconds`) and disk IOPS.
- **Worker OOM kills during evals:** Lower `EVAL_ITEM_CONCURRENCY` or raise `deploy.resources.limits.memory` for `worker` in `docker-compose.prod.yml`.
- **Single-instance limits:** Horizontal scaling covers `worker` replicas and `api` behind a load balancer. Postgres and Redis remain single instances in Docker Compose—move them to tuned dedicated hosts or managed Postgres/Redis only when single-host IOPS or RAM becomes the bottleneck.

---

## Final Go-Live Verification

- [ ] `docker compose ps` shows every service healthy and `restart: always` applied.
- [ ] `curl -fsS https://<api-host>/healthz` returns `{"db":true,"redis":true}`.
- [ ] Dashboard login persists across a page reload over HTTPS (`Secure` cookie active).
- [ ] Multiple users from different networks do **not** share the same login rate-limit bucket.
- [ ] Raw ports `3000`, `8000`, `5432`, and `6379` are unreachable from the public internet.
- [ ] A test trace ingested with an `ingest`-scoped API key appears in the dashboard within seconds.
- [ ] First Postgres backup completed and verified.
