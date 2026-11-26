<div align="center">

# Production-Grade Webhook Idempotency, Error-Classified DLQ & HITL Payload Patch-and-Replay Engine

[![n8n](https://img.shields.io/badge/n8n-2.49.6%20CE-EA4B71?style=for-the-badge&logo=n8n&logoColor=white)](https://n8n.io/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16.8-4169E1?style=for-the-badge&logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Redis](https://img.shields.io/badge/Redis-7.4.2-DC382D?style=for-the-badge&logo=redis&logoColor=white)](https://redis.io/)
[![Stack Cost](https://img.shields.io/badge/Stack%20Cost-%240%2Fmonth-2EA043?style=for-the-badge)](./docker-compose.yml)
[![Deterministic](https://img.shields.io/badge/Execution-100%25%20Deterministic-0969DA?style=for-the-badge)](#architecture)
[![E2E Tests](https://img.shields.io/badge/E2E%20Scenarios-7%20Verified-2EA043?style=for-the-badge)](./tests/TEST_REPORT.md)

**A drop-in `$0/month` resilience chassis for self-hosted n8n featuring constant-time HMAC-SHA256 verification, dual-layer Redis atomic lock + PostgreSQL transactional outbox deduplication, HTTP status error classification (`4xx` vs `429 Retry-After` vs `5xx`), stalled-worker rescue, and a token-gated JSON patch-and-replay UI.**

</div>

---

## Why This Exists (Real-World Pain & Template Gap)

Self-hosted n8n teams repeatedly hit the same three production reliability failures documented across the n8n Community and `r/n8n`:

1. **No native Dead-Letter Queue (DLQ) or replay workflow:** Engineers have had to improvise ad-hoc failure logs without structured replay or diff auditing ([n8n Community #298210](https://community.n8n.io/t/way-to-handle-dead-letter-queues-in-n8n-for-failed-jobs/298210), [Production-Readiness Checklist #296612](https://community.n8n.io/t/the-6-dimension-production-readiness-checklist-ive-been-using-on-every-n8n-workflow-review/296612)).
2. **Duplicate executions under concurrent webhook bursts & retries:** Stripe, Shopify, and GitHub routinely retry webhooks simultaneously; without an atomic lock + `UNIQUE` transactional outbox, n8n executes downstream side effects multiple times ([r/n8n duplicate executions under retries](https://www.reddit.com/r/n8n/comments/1rkuh6x/webhook_retries_can_cause_duplicate_executions_in/), [r/n8n making webhooks safe under concurrency](https://www.reddit.com/r/n8n/comments/1vztr0i/how_do_you_make_n8n_webhooks_safe_under/)).
3. **Silent worker drops in queue mode on n8n v2.x:** Workers killed mid-execution leave jobs stuck indefinitely without a TTL-based watchdog rescue ([r/n8n v2.0 queue-mode retry drops](https://www.reddit.com/r/n8n/comments/1uyf237/n8n_v20_quietly_broke_queuemode_retries_heres/)).

### Novelty Gap vs. `n8n.io/workflows`
- **Template `#21651`** requires paid **PagerDuty + Slack** subscriptions and lacks atomic Redis locking, `FOR UPDATE SKIP LOCKED` outbox claiming, `429 Retry-After` scheduling, and JSON payload patching.
- **Template `#20977`** only forwards failure notifications to Discord with zero persistence, backoff, stalled-worker recovery, or replay capability.
- **This repository** delivers a **100% open-source, `$0/month`**, 4-workflow nested resilience chassis backed by PostgreSQL (`proj05_dlq`) + Redis + pure-JS HMAC-SHA256 + a configurable local chaos target (`tests/mock_downstream.py`).

---

## Architecture

### System Topology (4 Nested Workflows)

```mermaid
flowchart TD
    Caller["Webhook Producer (Signed POST /webhook/p05/ingest)"] --> P0["00 Parent: Idempotent Webhook Ingress"]
    P0 -->|"Invalid HMAC"| R401["HTTP 401 Invalid Signature"]
    P0 -->|"Redis INCR > 1 or PG Conflict"| R200["HTTP 200 Duplicate Ignored"]
    P0 -->|"Redis INCR == 1 & PG INSERT"| PG[(PostgreSQL proj05_dlq.webhook_outbox)]
    P0 -->|"Immediate Response"| R202["HTTP 202 Accepted (outbox_id)"]
    P0 -.->|"Async Execute Workflow"| W1["01 Sub-WF: Outbox Async Worker (FOR UPDATE SKIP LOCKED)"]

    W1 -->|"POST /deliver (X-Outbox-Id, X-Idempotency-Key)"| DS["Downstream Target (proj05-mock-downstream:8105)"]
    DS -->|"2xx"| PG_OK["UPDATE status = completed"]
    DS -->|"400 / 429 / 503 / Timeout"| W2["02 Sub-WF: Error Classifier & Global Error Trigger"]

    W2 -->|"429 Retry-After"| PG_429["status = retry_scheduled (next_retry_at = NOW + Retry-After)"]
    W2 -->|"5xx & attempt < 5"| PG_5XX["status = retry_scheduled (exponential backoff 2^n)"]
    W2 -->|"Permanent 4xx or attempt >= 5"| DLQ[(proj05_dlq.dlq_events)]
    W2 -->|"DLQ Alert"| SINK["Alert Sink (mock-sink:8091/webhook/p05)"]

    CRON1["Schedule 1m / POST /webhook/p05/retry-sweep"] --> W3["03 Sub-WF: HITL Patcher, Sweeper & Stalled Watchdog"]
    CRON2["Schedule 2m / POST /webhook/p05/watchdog"] --> W3
    OPS["Authenticated Operator (POST /webhook/p05/dlq-replay or n8n Form)"] -->|"X-Replay-Token"| W3
    W3 -->|"Audit Field Diff"| AUDIT[(proj05_dlq.replay_audit_log)]
    W3 -->|"Reset & Dispatch"| W1
```

### Outbox & DLQ Lifecycle State Machine

```mermaid
stateDiagram-v2
    [*] --> pending: HMAC Valid + Redis Lock Won + PG INSERT
    pending --> locked_processing: Worker FOR UPDATE SKIP LOCKED
    locked_processing --> completed: Downstream HTTP 2xx
    locked_processing --> retry_scheduled: HTTP 429 (Retry-After) or 5xx (<5 attempts)
    locked_processing --> dlq_dead: Permanent 4xx or Exhausted Retries (>=5)
    locked_processing --> retry_scheduled: Stalled Watchdog (locked_at > TTL)
    retry_scheduled --> locked_processing: Retry Sweep (next_retry_at <= NOW)
    dlq_dead --> pending: Authenticated HITL Patch-and-Replay (diff audited)
    completed --> [*]
```

---

## Workflow Inventory (`workflows/`)

| Order | Workflow File | n8n Name | Trigger(s) | Responsibility |
| :---: | :--- | :--- | :--- | :--- |
| 1 | [`workflows/02_sub_error_classifier_backoff_scheduler.json`](./workflows/02_sub_error_classifier_backoff_scheduler.json) | `Classify Errors and Schedule Backoff` | `Execute Workflow Trigger`, `Error Trigger` | Classifies `429 Retry-After`, `5xx` exponential backoff, and permanent `4xx` -> `dlq_dead`; captures uncaught crashes across all workflows into `proj05_dlq.dlq_events` and dispatches alerts. |
| 2 | [`workflows/01_sub_outbox_async_worker.json`](./workflows/01_sub_outbox_async_worker.json) | `Process Outbox Async Worker` | `Execute Workflow Trigger` | Atomically claims due rows via `FOR UPDATE SKIP LOCKED`, calls downstream with `X-Outbox-Id` and `X-Idempotency-Key`, marks `completed` only on `2xx`, delegates failures to Sub-WF 2. |
| 3 | [`workflows/03_sub_hitl_payload_patcher_stalled_watchdog.json`](./workflows/03_sub_hitl_payload_patcher_stalled_watchdog.json) | `Patch DLQ Payloads and Rescue Stalled Workers` | `Schedule (1m/2m)`, `POST /webhook/p05/retry-sweep`, `POST /webhook/p05/watchdog`, `POST /webhook/p05/dlq-replay`, `n8n Form (p05/dlq-replay-form)` | Runs backoff sweeps, rescues stalled `locked_processing` rows past TTL, and gates JSON patch-and-replay behind `X-Replay-Token` with full diff auditing in `replay_audit_log`. |
| 4 | [`workflows/00_parent_idempotent_webhook_ingress.json`](./workflows/00_parent_idempotent_webhook_ingress.json) | `Ingest Idempotent Signed Webhooks` | `POST /webhook/p05/ingest` | Pure-JS constant-time HMAC-SHA256 validation (`401`), Redis atomic `INCR` mutex (`200 Duplicate Ignored`), Postgres `ON CONFLICT DO NOTHING` outbox insert, immediate `202 Accepted` + async Sub-WF 1 dispatch. |

---

## `$0/month` Stack Bill of Materials (Pinned Tags Only)

| Component | Image / Runtime | Monthly Cost | Role |
| :--- | :--- | :---: | :--- |
| **n8n Community Edition** | `docker.n8n.io/n8nio/n8n:2.49.6` | `$0` | Workflow orchestration, Webhooks, native Forms |
| **PostgreSQL** | `postgres:16.8-alpine` | `$0` | Isolated schema `proj05_dlq` (`webhook_outbox`, `dlq_events`, `replay_audit_log`) |
| **Redis** | `redis:7.4.2-alpine` | `$0` | Sub-millisecond atomic `INCR` + `EXPIRE` burst deduplication lock |
| **Chaos Mock Downstream** | `python:3.12.9-slim-bookworm` (`tests/mock_downstream.py`) | `$0` | Local configurable `200`/`400`/`429`/`503`/sequence chaos server on `:8105` |
| **Alert Sink** | `mock-sink:8091` (or free Telegram/Discord webhook) | `$0` | Zero-cost DLQ & stalled-worker alert receiver |
| **Total** | **100% Open Source & Self-Hosted** | **`$0/month`** | Zero paid SaaS APIs, zero external tokens required |

---

## 5-Minute Quickstart

### 1. Provision Schema & Start Chaos Sidecar
```bash
cp .env.example .env

# Apply isolated PostgreSQL schema + optional demo seed rows
docker exec -i shared-postgres psql -U n8n_admin -d n8n_portfolio < sql/schema.sql
docker exec -i shared-postgres psql -U n8n_admin -d n8n_portfolio < sql/seed_test_data.sql

# Build and start the local configurable chaos downstream target on port 8105
docker compose up -d --build
curl -s http://localhost:8105/health
```

### 2. Import & Activate Workflows
Import the 4 workflow JSON files in [`workflows/`](./workflows/) in deploy order (`02` -> `01` -> `03` -> `00`), bind your Postgres & Redis credentials, link the published Sub-WF IDs + Error Workflow (`02`), and publish all 4 workflows.

### 3. Run the Full Automated E2E Test Suite
```bash
python tests/run_tests.py
```
`tests/run_tests.py` uses **100% Python stdlib** (no `pip install` needed), executes all 7 live end-to-end scenarios against `http://localhost:5678`, verifies Postgres state transitions and downstream delivery counts, and updates [`tests/TEST_REPORT.md`](./tests/TEST_REPORT.md).

---

## Verified End-to-End Test Matrix

Full live execution proof (real HTTP status codes, real n8n execution IDs from `n8n_app.execution_entity`, and real PostgreSQL row state transitions) is captured in **[`tests/TEST_REPORT.md`](./tests/TEST_REPORT.md)**:

| # | Scenario | Verification Target |
| :---: | :--- | :--- |
| 1 | **10 Concurrent Identical Signed Webhooks** | `ThreadPoolExecutor(10)` + barrier burst -> **1x `202 Accepted`**, **9x `200 Duplicate Ignored`**, **exactly 1** downstream delivery |
| 2 | **Invalid & Missing HMAC-SHA256 Signatures** | Rejected with **`401 invalid_hmac_signature`**, **0** outbox rows written |
| 3 | **Downstream `503` Exponential Backoff** | `[503, 503, 200]` -> schedules `1s` then `2s` backoff, recovers to `completed` on attempt 3 |
| 4 | **Downstream `429 Retry-After` Honor** | `Retry-After: 4` -> early sweep skips row (`attempt_count` stays `1`), post-window sweep delivers `200` |
| 5a | **Unauthenticated DLQ Replay Guard** | Missing `X-Replay-Token` on `/webhook/p05/dlq-replay` rejected with **`401 Unauthorized`** |
| 5b | **Downstream `400` -> `dlq_dead` -> HITL Patch & Replay** | Missing `customer_id` lands in `dlq_dead` + alerts sink -> authenticated patch logs diff in `replay_audit_log`, resolves DLQ, completes `200` |
| 6 | **Stalled-Worker Watchdog Rescue** | Expired `locked_processing` row (`locked_at = NOW() - 10m`) rescued via `/webhook/p05/watchdog` -> delivered `200` |

---

## Security & Production Hardening Checklist

- [x] **Constant-time HMAC-SHA256 verification** on `/webhook/p05/ingest` implemented in pure JS (FIPS 180-4 / RFC 2104, zero external sandbox dependencies).
- [x] **Authenticated DLQ Replay Gate:** Both `POST /webhook/p05/dlq-replay` (`X-Replay-Token` / `Authorization: Bearer`) and `n8n Form` (`p05/dlq-replay-form`) reject unauthenticated requests with `401`.
- [x] **Parameterized SQL Only (`$1, $2...`):** Zero string interpolation in PostgreSQL queries across all 4 workflows.
- [x] **Exact Monetary Precision:** Monetary fields stored as `NUMERIC(12,2)` (never floating point).
- [x] **Pinned Container Tags:** `python:3.12.9-slim-bookworm`, `postgres:16.8-alpine`, `redis:7.4.2-alpine`, `docker.n8n.io/n8nio/n8n:2.49.6` (zero `:latest` tags).
- [x] **Zero Hardcoded Production Secrets:** All secrets externalized via `.env` (gitignored) and n8n encrypted credentials.
