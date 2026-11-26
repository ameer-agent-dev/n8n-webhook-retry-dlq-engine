# n8n-webhook-retry-dlq-engine: End-to-End Verification Test Report

**Run ID:** `b12af3a2`  
**Executed At:** `2026-11-26 08:35:08 UTC`  
**Target n8n Instance:** `http://localhost:5678` (local self-hosted n8n CE)  
**Mock Downstream Sidecar:** `http://localhost:8105` (`proj05-mock-downstream`)  
**Database Schema:** `proj05_dlq` (`n8n_portfolio`)  
**Overall Result:** **7/7 PASSED**

---

## Scenario Results Matrix

| # | Scenario | Status | HTTP Responses | Live n8n Execution ID(s) | Verified Postgres & Downstream Proof |
| :--- | :--- | :---: | :--- | :--- | :--- |
| 1 | Scenario 1: 10 Concurrent Identical Signed Webhooks (Burst Deduplication) | **PASS** | `1x 202 Accepted, 9x 200 Duplicate Ignored` | `412, 407, 408, 410, 409 (+5 more)` | outbox_id=8, dedup_layers=['redis_atomic_lock'], postgres_status=completed, attempt_count=1, mock_downstream_deliveries=1 |
| 2 | Scenario 2: Invalid & Missing HMAC-SHA256 Signature Rejected (HTTP 401) | **PASS** | `401 (bad sig), 401 (missing sig)` | `415, 416` | Both requests rejected with error=invalid_hmac_signature; 0 rows inserted into proj05_dlq.webhook_outbox |
| 3 | Scenario 3: Downstream 503 Exponential Backoff Retries and Recovery | **PASS** | `202 ingest -> [503, 503, 200] downstream` | `417, 420, 423` | outbox_id=9, backoff_delays=[1s, 2s], transitions=pending->retry_scheduled(x2)->completed, attempts=3 |
| 4 | Scenario 4: Downstream 429 Respects Retry-After Header Timestamp | **PASS** | `202 ingest -> 429 (Retry-After: 4) -> 200` | `425, 428, 430` | outbox_id=10, retry_after_seconds=4, early_sweep_skipped=True (attempt_count stayed 1), post_window_sweep=completed (attempt_count=2) |
| 5 | Scenario 5a: Unauthenticated DLQ Replay Guard Rejected (HTTP 401) | **PASS** | `401 Unauthorized` | `435` | Missing X-Replay-Token rejected cleanly before touching dlq_dead outbox_id=11 |
| 6 | Scenario 5: Downstream 400 -> dlq_dead -> Authenticated HITL JSON Patch & Replay (200) | **PASS** | `202 ingest -> 400 dlq_dead -> 200 replay completed` | `432, 436` | outbox_id=11, dlq_event_id=3, audit_id=2, diff_added=customer_id:cust_patched_05, dlq_resolved=True, mock_sink_alert=1 |
| 7 | Scenario 6: Stalled locked_processing Row Rescued by Watchdog | **PASS** | `200 watchdog -> 200 downstream` | `438` | outbox_id=12 (locked_at=NOW()-10m > 120s TTL) rescued, transition=locked_processing->retry_scheduled->completed, mock_sink_rescue_event=1 |

---

