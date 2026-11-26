<div align="center">

# n8n Webhook Retry & DLQ Engine

**Drop-in n8n webhook reliability layer with HMAC verification, Redis idempotency locks, PostgreSQL transactional outbox, smart 4xx/429/5xx retries, and 1-click JSON replay.**

[![n8n](https://img.shields.io/badge/n8n-2.49.6-EA4B71?style=for-the-badge&logo=n8n&logoColor=white)](https://n8n.io/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16.8-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Redis](https://img.shields.io/badge/Redis-7.4.2-DC382D?style=for-the-badge&logo=redis&logoColor=white)](https://redis.io/)
[![Self-Hosted](https://img.shields.io/badge/$0%2Fmo-Self--Hosted-16A34A?style=for-the-badge)](docker-compose.yml)
[![MIT License](https://img.shields.io/badge/License-MIT-0F172A?style=for-the-badge)](LICENSE)

</div>

## The Problem It Solves

Webhooks fail in messy ways in production: upstream providers fire duplicate deliveries during network hiccups, downstream APIs throw 429 rate limits or 503 outages, and a malformed 422 payload silently drops revenue data unless someone digs through execution logs. n8n builders run into this constantly in [r/n8n: Webhook retries can cause duplicate executions](https://www.reddit.com/r/n8n/comments/1rkuh6x/webhook_retries_can_cause_duplicate_executions_in/) and [r/n8n: How do you make n8n webhooks safe under concurrency?](https://www.reddit.com/r/n8n/comments/1vztr0i/how_do_you_make_n8n_webhooks_safe_under/).

This engine adds a fail-closed, production-style outbox pattern in front of any downstream webhook consumer. It verifies HMAC-SHA256 signatures, blocks duplicates across both Redis and PostgreSQL, responds `202 Accepted` immediately so callers never time out, retries transient 429/5xx failures with exponential backoff, parks permanent 4xx errors in a Dead-Letter Queue, and lets operators patch and replay dead payloads with full audit logs.

## How It Works

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/architecture-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="docs/architecture-light.svg">
    <img alt="Architecture Diagram" src="docs/architecture-light.svg" width="100%">
  </picture>
</p>

*Source: [docs/architecture.mmd](docs/architecture.mmd)*

- **Fail-closed security:** Requires `PROJ05_HMAC_SECRET` for ingress and `PROJ05_REPLAY_TOKEN` for replay endpoints; missing environment variables fail closed with HTTP 500 instead of falling back to hardcoded dev secrets.
- **Dual-layer idempotency:** Combines atomic Redis `INCR` locks with a PostgreSQL `UNIQUE(idempotency_key)` outbox table so concurrent duplicate webhooks execute once and only once.
- **Error-aware retry vs. DLQ routing:** Separates transient HTTP 429/5xx/timeout errors (scheduled backoff retries) from permanent 4xx schema failures (immediate DLQ quarantine).
- **Stalled-row watchdog and audited replay:** Automatically rescues outbox rows stuck in `processing` after worker crashes, and lets operators fix broken JSON payloads via API or n8n Form while storing before/after SHA-256 diffs.

## Zero-Cost Stack ($0/month)

| Component | Tool / Image | Role |
| :--- | :--- | :--- |
| Workflow Engine | `docker.n8n.io/n8nio/n8n:2.49.6` | Handles ingress, async delivery, retry classification, and replay |
| Transactional Outbox | `postgres:16.8-alpine` | Stores outbox rows, DLQ state, and operator replay audit diffs |
| Concurrency Lock | `redis:7.4.2-alpine` | Atomic short-window deduplication under burst webhook traffic |
| Local Test Sidecars | `./mock-downstream` + `./mock-sink` | Simulates 200, 422, 429, and 503 downstream responses and alerts |

## Quickstart (5 Minutes on Localhost)

```bash
git clone https://github.com/ameer-agent-dev/n8n-webhook-retry-dlq-engine.git
cd n8n-webhook-retry-dlq-engine
cp .env.example .env
# Edit .env to set PROJ05_HMAC_SECRET and PROJ05_REPLAY_TOKEN
docker compose up -d --build
```

Open `http://localhost:5678`, create a Personal API Key (`Settings -> n8n API`), set `N8N_API_KEY` in `.env`, and import all four linked workflows:

```bash
python3 scripts/import_and_link.py
```

Bind your `Postgres` and `Redis` credentials in n8n and send signed events to `POST http://localhost:5678/webhook/p05/ingest`.

## Included Workflows & Client Deployment

| Workflow File | Display Name | Trigger | Purpose |
| :--- | :--- | :--- | :--- |
| [`00_parent_idempotent_webhook_ingress.json`](workflows/00_parent_idempotent_webhook_ingress.json) | `[Webhook DLQ Engine] 1. Idempotent Webhook Ingress` | `POST /webhook/p05/ingest` | Validates HMAC, deduplicates via Redis + Postgres, responds 202 |
| [`01_sub_outbox_async_worker.json`](workflows/01_sub_outbox_async_worker.json) | `[Webhook DLQ Engine] 2. Outbox Async Delivery Worker` | Sub-workflow | Claims due outbox rows and delivers payloads to target URLs |
| [`02_sub_error_classifier_backoff_scheduler.json`](workflows/02_sub_error_classifier_backoff_scheduler.json) | `[Webhook DLQ Engine] 3. Error Classifier & Backoff Scheduler` | Sub-workflow | Classifies 4xx vs 429/5xx, computes backoff, and alerts on DLQ |
| [`03_sub_hitl_payload_patcher_stalled_watchdog.json`](workflows/03_sub_hitl_payload_patcher_stalled_watchdog.json) | `[Webhook DLQ Engine] 4. Payload Patcher & Stalled Watchdog` | Schedule / Webhooks / Form / Error Trigger | Rescues stalled jobs and runs token-gated JSON patch-and-replay |

For client deployments on a VPS or n8n Cloud, set strong random values for `PROJ05_HMAC_SECRET` and `PROJ05_REPLAY_TOKEN`, point `PROJ05_DOWNSTREAM_URL` to your ERP/CRM webhook target, and wire the alert webhook to Slack, Teams, or Discord.

## Testing & License

End-to-end verification tests live in [`tests/run_tests.py`](tests/run_tests.py), with verified results in [`tests/TEST_REPORT.md`](tests/TEST_REPORT.md). Released under the [MIT License](LICENSE).
