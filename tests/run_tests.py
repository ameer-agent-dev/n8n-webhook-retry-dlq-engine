#!/usr/bin/env python3
"""
End-to-End Test Suite for Project 05 (`n8n-05-webhook-idempotency-dlq-replay`).

100% Python standard library (zero external pip dependencies).
Runs 7 live end-to-end verification tests (all 6 mandatory Master Prompt 5 scenarios
plus the unauthenticated 401 DLQ replay guard) against live local n8n (http://localhost:5678),
Redis, PostgreSQL schema `proj05_dlq`, `proj05-mock-downstream` (http://localhost:8105),
and `shared-mock-sink` (http://localhost:8091), then writes `tests/TEST_REPORT.md`.
"""

from __future__ import annotations

import concurrent.futures
import datetime
import hashlib
import hmac
import json
import os
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from typing import Any


N8N_BASE_URL = os.environ.get("N8N_BASE_URL", "http://localhost:5678").rstrip("/")
MOCK_DOWNSTREAM_URL = os.environ.get("MOCK_DOWNSTREAM_URL", "http://localhost:8105").rstrip("/")
MOCK_SINK_URL = os.environ.get("MOCK_SINK_URL", "http://localhost:8091").rstrip("/")
HMAC_SECRET = os.environ.get("PROJ05_HMAC_SECRET", "dev-proj05-hmac-secret")
REPLAY_TOKEN = os.environ.get("PROJ05_REPLAY_TOKEN", "dev-proj05-replay-token")

REPO_ROOT = Path(__file__).resolve().parent.parent
REPORT_PATH = REPO_ROOT / "tests" / "TEST_REPORT.md"


def utc_now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def _normalize_json_numbers(obj: Any) -> Any:
    if isinstance(obj, bool):
        return obj
    if isinstance(obj, float) and obj.is_integer():
        return int(obj)
    if isinstance(obj, dict):
        return {k: _normalize_json_numbers(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_normalize_json_numbers(v) for v in obj]
    return obj


def canonical_json(obj: Any) -> str:
    return json.dumps(_normalize_json_numbers(obj), sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def sign_payload(payload: dict[str, Any], secret: str = HMAC_SECRET) -> tuple[bytes, str]:
    raw_str = canonical_json(payload)
    raw_bytes = raw_str.encode("utf-8")
    digest = hmac.new(secret.encode("utf-8"), raw_bytes, hashlib.sha256).hexdigest()
    return raw_bytes, f"sha256={digest}"


def http_request_json(
    method: str,
    url: str,
    body_obj: Any = None,
    raw_bytes: bytes | None = None,
    headers: dict[str, str] | None = None,
    timeout: float = 20.0,
) -> tuple[int, Any, dict[str, str]]:
    req_headers = {"Accept": "application/json"}
    data: bytes | None = None
    if raw_bytes is not None:
        data = raw_bytes
        req_headers["Content-Type"] = "application/json"
    elif body_obj is not None:
        data = canonical_json(body_obj).encode("utf-8")
        req_headers["Content-Type"] = "application/json"
    if headers:
        req_headers.update(headers)

    req = urllib.request.Request(url=url, data=data, headers=req_headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            status = resp.status
            resp_headers = {k.lower(): v for k, v in resp.headers.items()}
            text = resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as err:
        status = err.code
        resp_headers = {k.lower(): v for k, v in err.headers.items()}
        text = err.read().decode("utf-8", errors="replace")

    try:
        parsed = json.loads(text) if text.strip() else {}
    except Exception:
        parsed = {"_raw": text}
    return status, parsed, resp_headers


def psql_query_json(sql: str, database: str = "n8n_portfolio") -> list[dict[str, Any]]:
    wrapped = f"SELECT COALESCE(json_agg(t), '[]'::json) FROM ({sql}) t;"
    cmd = [
        "wsl",
        "-d",
        "Ubuntu",
        "-u",
        "root",
        "--",
        "docker",
        "exec",
        "-i",
        "shared-postgres",
        "psql",
        "-U",
        "n8n_admin",
        "-d",
        database,
        "-t",
        "-A",
        "-c",
        wrapped,
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=20, check=True)
    out = res.stdout.strip()
    if not out:
        return []
    return json.loads(out)


def psql_exec(sql: str, database: str = "n8n_portfolio") -> str:
    cmd = [
        "wsl",
        "-d",
        "Ubuntu",
        "-u",
        "root",
        "--",
        "docker",
        "exec",
        "-i",
        "shared-postgres",
        "psql",
        "-U",
        "n8n_admin",
        "-d",
        database,
        "-t",
        "-A",
        "-c",
        sql,
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, timeout=20, check=True)
    return res.stdout.strip()


def poll_outbox_row(
    idempotency_key: str,
    predicate,
    timeout_sec: float = 15.0,
    interval_sec: float = 0.4,
) -> dict[str, Any]:
    deadline = time.time() + timeout_sec
    last_row: dict[str, Any] = {}
    safe_key = idempotency_key.replace("'", "''")
    sql = (
        "SELECT id, idempotency_key, status, attempt_count, max_attempts, "
        "last_http_status, last_error, retry_after_seconds, amount_usd::text AS amount_usd, "
        "next_retry_at, locked_at, completed_at, "
        "EXTRACT(EPOCH FROM (next_retry_at - NOW())) AS secs_until_retry "
        f"FROM proj05_dlq.webhook_outbox WHERE idempotency_key = '{safe_key}'"
    )
    while time.time() < deadline:
        rows = psql_query_json(sql)
        if rows:
            last_row = rows[0]
            if predicate(last_row):
                return last_row
        time.sleep(interval_sec)
    raise AssertionError(
        f"Timed out waiting for outbox row {idempotency_key}. Last state: {json.dumps(last_row)}"
    )


def mock_reset() -> None:
    status, data, _ = http_request_json("POST", f"{MOCK_DOWNSTREAM_URL}/admin/reset", {})
    assert status == 200 and data.get("ok") is True, f"Mock reset failed: {status} {data}"


def mock_set_mode(**kwargs: Any) -> None:
    status, data, _ = http_request_json("POST", f"{MOCK_DOWNSTREAM_URL}/admin/mode", kwargs)
    assert status == 200 and data.get("ok") is True, f"Mock set_mode failed: {status} {data}"


def mock_get_deliveries() -> dict[str, Any]:
    status, data, _ = http_request_json("GET", f"{MOCK_DOWNSTREAM_URL}/admin/deliveries")
    assert status == 200, f"Mock get deliveries failed: {status} {data}"
    return data


def get_p05_sink_messages() -> list[dict[str, Any]]:
    status, data, _ = http_request_json("GET", f"{MOCK_SINK_URL}/messages")
    if status != 200:
        return []
    messages = data if isinstance(data, list) else data.get("messages", [])
    matched = []
    for m in messages:
        path = str(m.get("path", ""))
        body = m.get("body", {})
        if "/p05" in path or (isinstance(body, dict) and str(body.get("channel", "")).startswith("proj05_")):
            matched.append(m)
    return matched


def fetch_recent_n8n_executions(since_iso: str) -> list[dict[str, Any]]:
    sql = (
        'SELECT e.id::text AS execution_id, w.id AS workflow_id, w.name AS workflow_name, '
        'e.status, e."startedAt" AS started_at, e."stoppedAt" AS stopped_at '
        'FROM public.execution_entity e '
        'JOIN public.workflow_entity w ON w.id = e."workflowId" '
        f"WHERE e.\"startedAt\" >= '{since_iso}'::timestamptz "
        "AND w.name IN ("
        "'Ingest Idempotent Signed Webhooks', "
        "'Process Outbox Async Worker', "
        "'Classify Errors and Schedule Backoff', "
        "'Patch DLQ Payloads and Rescue Stalled Workers'"
        ") ORDER BY e.id DESC LIMIT 80"
    )
    try:
        return psql_query_json(sql, database="n8n_app")
    except Exception:
        return []


def run_all_tests() -> int:
    run_id = uuid.uuid4().hex[:8]
    started_at_iso = datetime.datetime.now(datetime.timezone.utc).isoformat()
    results: list[dict[str, Any]] = []

    print(f"=== Project 05 E2E Test Suite (run_id={run_id}) ===", flush=True)

    # Pre-check mock downstream health
    h_status, h_data, _ = http_request_json("GET", f"{MOCK_DOWNSTREAM_URL}/health")
    assert h_status == 200 and h_data.get("status") == "ok", f"Mock downstream unhealthy: {h_status} {h_data}"

    # ------------------------------------------------------------------
    # SCENARIO 1: 10 Concurrent Identical Signed Webhooks
    # ------------------------------------------------------------------
    s1_name = "Scenario 1: 10 Concurrent Identical Signed Webhooks (Burst Deduplication)"
    print(f"\n[RUN] {s1_name}", flush=True)
    try:
        mock_reset()
        mock_set_mode(mode="200")
        idem_key = f"p05-s1-burst-{run_id}"
        payload = {
            "idempotency_key": idem_key,
            "event_type": "order.created",
            "customer_id": "cust_burst_01",
            "amount_usd": 125.50,
            "source_system": "stripe-burst-test",
        }
        raw_bytes, sig = sign_payload(payload)
        barrier = threading.Barrier(10)

        def fire_one(idx: int) -> tuple[int, int, Any]:
            barrier.wait(timeout=10)
            st, body, _ = http_request_json(
                "POST",
                f"{N8N_BASE_URL}/webhook/p05/ingest",
                raw_bytes=raw_bytes,
                headers={
                    "X-Webhook-Signature": sig,
                    "X-Idempotency-Key": idem_key,
                    "X-Source-System": "stripe-burst-test",
                },
            )
            return idx, st, body

        with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
            futs = [pool.submit(fire_one, i) for i in range(10)]
            responses = [f.result(timeout=30) for f in futs]

        accepted = [r for r in responses if r[1] == 202 and isinstance(r[2], dict) and r[2].get("status") == "accepted"]
        duplicates = [
            r for r in responses if r[1] == 200 and isinstance(r[2], dict) and r[2].get("status") == "duplicate_ignored"
        ]
        assert len(accepted) == 1, f"Expected exactly 1 HTTP 202 accepted, got {len(accepted)}: {responses}"
        assert len(duplicates) == 9, f"Expected exactly 9 HTTP 200 duplicate_ignored, got {len(duplicates)}: {responses}"

        outbox_row = poll_outbox_row(idem_key, lambda r: r.get("status") == "completed", timeout_sec=15)
        time.sleep(1.0)  # allow any stray duplicate worker (if one existed) to surface
        deliveries_snap = mock_get_deliveries()
        matching_deliveries = [d for d in deliveries_snap["deliveries"] if d.get("idempotency_key") == idem_key]
        assert len(matching_deliveries) == 1, f"Expected exactly 1 downstream delivery, got {len(matching_deliveries)}"
        assert matching_deliveries[0]["http_status"] == 200
        assert int(outbox_row["attempt_count"]) == 1
        assert str(outbox_row["amount_usd"]) == "125.50"

        exec_ids = [str(r[2].get("execution_id", "")) for r in responses if isinstance(r[2], dict) and r[2].get("execution_id")]
        dup_layers = sorted({str(r[2].get("dedup_layer", "")) for r in duplicates})
        results.append({
            "scenario": s1_name,
            "passed": True,
            "http_codes": "1x 202 Accepted, 9x 200 Duplicate Ignored",
            "execution_ids": ", ".join(exec_ids[:5]) + (f" (+{len(exec_ids) - 5} more)" if len(exec_ids) > 5 else ""),
            "details": (
                f"outbox_id={outbox_row['id']}, dedup_layers={dup_layers}, "
                f"postgres_status=completed, attempt_count=1, mock_downstream_deliveries=1"
            ),
        })
        print(f"  [PASS] 1x 202 + 9x 200 ({dup_layers}), downstream_deliveries=1, outbox_id={outbox_row['id']}", flush=True)
    except Exception as exc:
        results.append({
            "scenario": s1_name,
            "passed": False,
            "http_codes": "ERROR",
            "execution_ids": "-",
            "details": str(exc),
        })
        print(f"  [FAIL] {exc}", flush=True)

    # ------------------------------------------------------------------
    # SCENARIO 2: Invalid & Missing HMAC Signature Rejected with 401
    # ------------------------------------------------------------------
    s2_name = "Scenario 2: Invalid & Missing HMAC-SHA256 Signature Rejected (HTTP 401)"
    print(f"\n[RUN] {s2_name}", flush=True)
    try:
        bad_key = f"p05-s2-badhmac-{run_id}"
        miss_key = f"p05-s2-misshmac-{run_id}"
        p_bad = {"idempotency_key": bad_key, "customer_id": "cust_evil", "amount_usd": 999.00}
        p_miss = {"idempotency_key": miss_key, "customer_id": "cust_evil", "amount_usd": 50.00}

        st_bad, body_bad, _ = http_request_json(
            "POST",
            f"{N8N_BASE_URL}/webhook/p05/ingest",
            body_obj=p_bad,
            headers={
                "X-Webhook-Signature": "sha256=00000000000000000000000000000000000000000000000000000000deadbeef",
                "X-Idempotency-Key": bad_key,
            },
        )
        st_miss, body_miss, _ = http_request_json(
            "POST",
            f"{N8N_BASE_URL}/webhook/p05/ingest",
            body_obj=p_miss,
            headers={"X-Idempotency-Key": miss_key},
        )
        assert st_bad == 401 and body_bad.get("error") == "invalid_hmac_signature", f"Bad HMAC: {st_bad} {body_bad}"
        assert st_miss == 401 and body_miss.get("error") == "invalid_hmac_signature", f"Missing HMAC: {st_miss} {body_miss}"

        rows = psql_query_json(
            f"SELECT id FROM proj05_dlq.webhook_outbox WHERE idempotency_key IN ('{bad_key}', '{miss_key}')"
        )
        assert len(rows) == 0, f"Rejected HMAC requests must not persist outbox rows: {rows}"

        eids = [str(body_bad.get("execution_id", "")), str(body_miss.get("execution_id", ""))]
        results.append({
            "scenario": s2_name,
            "passed": True,
            "http_codes": "401 (bad sig), 401 (missing sig)",
            "execution_ids": ", ".join([e for e in eids if e]),
            "details": "Both requests rejected with error=invalid_hmac_signature; 0 rows inserted into proj05_dlq.webhook_outbox",
        })
        print(f"  [PASS] 401 on bad & missing HMAC signatures; 0 outbox rows created", flush=True)
    except Exception as exc:
        results.append({
            "scenario": s2_name,
            "passed": False,
            "http_codes": "ERROR",
            "execution_ids": "-",
            "details": str(exc),
        })
        print(f"  [FAIL] {exc}", flush=True)

    # ------------------------------------------------------------------
    # SCENARIO 3: Downstream 503 Exponential Backoff & Recovery
    # ------------------------------------------------------------------
    s3_name = "Scenario 3: Downstream 503 Exponential Backoff Retries and Recovery"
    print(f"\n[RUN] {s3_name}", flush=True)
    try:
        mock_reset()
        mock_set_mode(mode="sequence", sequence=[503, 503, 200])
        idem_key = f"p05-s3-503backoff-{run_id}"
        payload = {
            "idempotency_key": idem_key,
            "event_type": "payment.settled",
            "customer_id": "cust_503_01",
            "amount_usd": 75.25,
        }
        raw_bytes, sig = sign_payload(payload)
        st_in, body_in, _ = http_request_json(
            "POST",
            f"{N8N_BASE_URL}/webhook/p05/ingest",
            raw_bytes=raw_bytes,
            headers={"X-Webhook-Signature": sig, "X-Idempotency-Key": idem_key},
        )
        assert st_in == 202 and body_in.get("status") == "accepted", f"Ingress failed: {st_in} {body_in}"
        outbox_id = int(body_in["outbox_id"])

        row1 = poll_outbox_row(
            idem_key,
            lambda r: r.get("status") == "retry_scheduled" and int(r.get("attempt_count", 0)) == 1,
            timeout_sec=15,
        )
        assert int(row1["last_http_status"]) == 503
        delay1 = int(row1["retry_after_seconds"])
        assert delay1 == 1, f"Expected 1s backoff on attempt 1, got {delay1}"

        time.sleep(1.6)
        st_sw1, body_sw1, _ = http_request_json(
            "POST", f"{N8N_BASE_URL}/webhook/p05/retry-sweep", {"outbox_id": outbox_id}
        )
        assert st_sw1 == 200, f"Sweep 1 failed: {st_sw1} {body_sw1}"

        row2 = poll_outbox_row(
            idem_key,
            lambda r: r.get("status") == "retry_scheduled" and int(r.get("attempt_count", 0)) == 2,
            timeout_sec=10,
        )
        assert int(row2["last_http_status"]) == 503
        delay2 = int(row2["retry_after_seconds"])
        assert delay2 == 2, f"Expected exponential 2s backoff on attempt 2, got {delay2}"

        time.sleep(2.6)
        st_sw2, body_sw2, _ = http_request_json(
            "POST", f"{N8N_BASE_URL}/webhook/p05/retry-sweep", {"outbox_id": outbox_id}
        )
        assert st_sw2 == 200, f"Sweep 2 failed: {st_sw2} {body_sw2}"

        row3 = poll_outbox_row(idem_key, lambda r: r.get("status") == "completed", timeout_sec=10)
        assert int(row3["attempt_count"]) == 3
        assert int(row3["last_http_status"]) == 200

        deliv = [d["http_status"] for d in mock_get_deliveries()["deliveries"] if d.get("idempotency_key") == idem_key]
        assert deliv == [503, 503, 200], f"Expected delivery sequence [503, 503, 200], got {deliv}"

        eids = [str(body_in.get("execution_id", "")), str(body_sw1.get("execution_id", "")), str(body_sw2.get("execution_id", ""))]
        results.append({
            "scenario": s3_name,
            "passed": True,
            "http_codes": "202 ingest -> [503, 503, 200] downstream",
            "execution_ids": ", ".join([e for e in eids if e]),
            "details": (
                f"outbox_id={outbox_id}, backoff_delays=[{delay1}s, {delay2}s], "
                f"transitions=pending->retry_scheduled(x2)->completed, attempts=3"
            ),
        })
        print(f"  [PASS] 503 backoff [{delay1}s -> {delay2}s] recovered on attempt 3 (200)", flush=True)
    except Exception as exc:
        results.append({
            "scenario": s3_name,
            "passed": False,
            "http_codes": "ERROR",
            "execution_ids": "-",
            "details": str(exc),
        })
        print(f"  [FAIL] {exc}", flush=True)

    # ------------------------------------------------------------------
    # SCENARIO 4: Downstream 429 Respects Retry-After Timestamp
    # ------------------------------------------------------------------
    s4_name = "Scenario 4: Downstream 429 Respects Retry-After Header Timestamp"
    print(f"\n[RUN] {s4_name}", flush=True)
    try:
        mock_reset()
        mock_set_mode(mode="sequence", sequence=[429, 200], retry_after=4)
        idem_key = f"p05-s4-429retry-{run_id}"
        payload = {
            "idempotency_key": idem_key,
            "event_type": "inventory.sync",
            "customer_id": "cust_429_01",
            "amount_usd": 19.00,
        }
        raw_bytes, sig = sign_payload(payload)
        st_in, body_in, _ = http_request_json(
            "POST",
            f"{N8N_BASE_URL}/webhook/p05/ingest",
            raw_bytes=raw_bytes,
            headers={"X-Webhook-Signature": sig, "X-Idempotency-Key": idem_key},
        )
        assert st_in == 202, f"Ingress failed: {st_in} {body_in}"
        outbox_id = int(body_in["outbox_id"])

        row1 = poll_outbox_row(
            idem_key,
            lambda r: r.get("status") == "retry_scheduled" and int(r.get("last_http_status") or 0) == 429,
            timeout_sec=15,
        )
        assert int(row1["retry_after_seconds"]) == 4, f"Expected retry_after_seconds=4, got {row1}"
        assert float(row1.get("secs_until_retry") or 0) > 0.5, f"Expected future next_retry_at, got {row1}"

        # Early sweep MUST NOT claim row before next_retry_at
        st_early, body_early, _ = http_request_json(
            "POST", f"{N8N_BASE_URL}/webhook/p05/retry-sweep", {"outbox_id": outbox_id}
        )
        assert st_early == 200
        row_early = psql_query_json(
            f"SELECT status, attempt_count FROM proj05_dlq.webhook_outbox WHERE id = {outbox_id}"
        )[0]
        assert row_early["status"] == "retry_scheduled" and int(row_early["attempt_count"]) == 1, (
            f"Early sweep violated Retry-After window! Row: {row_early}"
        )

        # Wait until after Retry-After=4s expires
        time.sleep(4.6)
        st_due, body_due, _ = http_request_json(
            "POST", f"{N8N_BASE_URL}/webhook/p05/retry-sweep", {"outbox_id": outbox_id}
        )
        assert st_due == 200
        row2 = poll_outbox_row(idem_key, lambda r: r.get("status") == "completed", timeout_sec=10)
        assert int(row2["attempt_count"]) == 2 and int(row2["last_http_status"]) == 200

        deliv = [d["http_status"] for d in mock_get_deliveries()["deliveries"] if d.get("idempotency_key") == idem_key]
        assert deliv == [429, 200], f"Expected [429, 200], got {deliv}"

        eids = [str(body_in.get("execution_id", "")), str(body_early.get("execution_id", "")), str(body_due.get("execution_id", ""))]
        results.append({
            "scenario": s4_name,
            "passed": True,
            "http_codes": "202 ingest -> 429 (Retry-After: 4) -> 200",
            "execution_ids": ", ".join([e for e in eids if e]),
            "details": (
                f"outbox_id={outbox_id}, retry_after_seconds=4, early_sweep_skipped=True (attempt_count stayed 1), "
                f"post_window_sweep=completed (attempt_count=2)"
            ),
        })
        print(f"  [PASS] 429 Retry-After=4s honored (early sweep skipped, due sweep succeeded 200)", flush=True)
    except Exception as exc:
        results.append({
            "scenario": s4_name,
            "passed": False,
            "http_codes": "ERROR",
            "execution_ids": "-",
            "details": str(exc),
        })
        print(f"  [FAIL] {exc}", flush=True)

    # ------------------------------------------------------------------
    # SCENARIO 5 (+ 5b Auth Guard): 400 -> dlq_dead -> Unauth 401 -> HITL Patch & Replay 200
    # ------------------------------------------------------------------
    s5a_name = "Scenario 5a: Unauthenticated DLQ Replay Guard Rejected (HTTP 401)"
    s5_name = "Scenario 5: Downstream 400 -> dlq_dead -> Authenticated HITL JSON Patch & Replay (200)"
    print(f"\n[RUN] {s5_name}", flush=True)
    dlq_outbox_id = 0
    try:
        mock_reset()
        mock_set_mode(mode="200", require_field="customer_id")
        idem_key = f"p05-s5-dlq400-{run_id}"
        bad_payload = {
            "idempotency_key": idem_key,
            "event_type": "invoice.created",
            "amount_usd": 310.75,
            "notes": "Intentionally missing customer_id to trigger permanent 400",
        }
        raw_bytes, sig = sign_payload(bad_payload)
        st_in, body_in, _ = http_request_json(
            "POST",
            f"{N8N_BASE_URL}/webhook/p05/ingest",
            raw_bytes=raw_bytes,
            headers={"X-Webhook-Signature": sig, "X-Idempotency-Key": idem_key},
        )
        assert st_in == 202, f"Ingress failed: {st_in} {body_in}"
        dlq_outbox_id = int(body_in["outbox_id"])

        row_dlq = poll_outbox_row(idem_key, lambda r: r.get("status") == "dlq_dead", timeout_sec=15)
        assert int(row_dlq["last_http_status"]) == 400
        assert int(row_dlq["attempt_count"]) == 1

        dlq_rows = psql_query_json(
            f"SELECT id, error_class, http_status, resolved FROM proj05_dlq.dlq_events WHERE outbox_id = {dlq_outbox_id}"
        )
        assert len(dlq_rows) >= 1 and dlq_rows[0]["error_class"] == "permanent_4xx" and dlq_rows[0]["resolved"] is False

        # Verify DLQ alert posted to mock-sink
        time.sleep(0.5)
        sink_msgs = get_p05_sink_messages()
        dlq_alerts = [
            m for m in sink_msgs
            if isinstance(m.get("body"), dict)
            and m["body"].get("event") == "dlq_dead"
            and int(m["body"].get("outbox_id") or 0) == dlq_outbox_id
        ]
        assert len(dlq_alerts) >= 1, f"Expected DLQ alert in mock-sink for outbox_id={dlq_outbox_id}"

        # Scenario 5a: Unauthenticated replay MUST return 401
        st_unauth, body_unauth, _ = http_request_json(
            "POST",
            f"{N8N_BASE_URL}/webhook/p05/dlq-replay",
            {"outbox_id": dlq_outbox_id, "patched_payload": {"customer_id": "hacker"}},
        )
        assert st_unauth == 401 and body_unauth.get("error") == "unauthorized", f"Expected 401 unauth: {st_unauth} {body_unauth}"
        results.append({
            "scenario": s5a_name,
            "passed": True,
            "http_codes": "401 Unauthorized",
            "execution_ids": str(body_unauth.get("execution_id", "")),
            "details": f"Missing X-Replay-Token rejected cleanly before touching dlq_dead outbox_id={dlq_outbox_id}",
        })
        print(f"  [PASS] Unauthenticated /webhook/p05/dlq-replay rejected with 401", flush=True)

        # Authenticated HITL JSON patch-and-replay
        patched_payload = dict(bad_payload)
        patched_payload["customer_id"] = "cust_patched_05"
        st_rep, body_rep, _ = http_request_json(
            "POST",
            f"{N8N_BASE_URL}/webhook/p05/dlq-replay",
            {
                "outbox_id": dlq_outbox_id,
                "operator_id": "sre-automated-test",
                "reason": "Backfilled missing customer_id after 400 validation error",
                "patched_payload": patched_payload,
            },
            headers={"X-Replay-Token": REPLAY_TOKEN},
        )
        assert st_rep == 200 and body_rep.get("ok") is True, f"Replay failed: {st_rep} {body_rep}"
        assert body_rep.get("replay_outcome") == "completed", f"Unexpected replay_outcome: {body_rep}"
        assert body_rep.get("diff", {}).get("added", {}).get("customer_id") == "cust_patched_05"

        row_done = poll_outbox_row(idem_key, lambda r: r.get("status") == "completed", timeout_sec=10)
        assert int(row_done["last_http_status"]) == 200

        audit_rows = psql_query_json(
            f"SELECT id, operator_id, replay_outcome, json_diff FROM proj05_dlq.replay_audit_log WHERE outbox_id = {dlq_outbox_id} ORDER BY id DESC LIMIT 1"
        )
        assert len(audit_rows) == 1 and audit_rows[0]["replay_outcome"] == "completed"
        assert audit_rows[0]["json_diff"]["added"]["customer_id"] == "cust_patched_05"

        dlq_after = psql_query_json(
            f"SELECT resolved FROM proj05_dlq.dlq_events WHERE outbox_id = {dlq_outbox_id} ORDER BY id DESC LIMIT 1"
        )[0]
        assert dlq_after["resolved"] is True

        eids = [str(body_in.get("execution_id", "")), str(body_rep.get("execution_id", ""))]
        results.append({
            "scenario": s5_name,
            "passed": True,
            "http_codes": "202 ingest -> 400 dlq_dead -> 200 replay completed",
            "execution_ids": ", ".join([e for e in eids if e]),
            "details": (
                f"outbox_id={dlq_outbox_id}, dlq_event_id={dlq_rows[0]['id']}, audit_id={audit_rows[0]['id']}, "
                f"diff_added=customer_id:cust_patched_05, dlq_resolved=True, mock_sink_alert=1"
            ),
        })
        print(f"  [PASS] 400 -> dlq_dead -> HITL patch & replay completed 200 (audit_id={audit_rows[0]['id']})", flush=True)
    except Exception as exc:
        if not any(r["scenario"] == s5a_name for r in results):
            results.append({"scenario": s5a_name, "passed": False, "http_codes": "SKIPPED", "execution_ids": "-", "details": str(exc)})
        results.append({
            "scenario": s5_name,
            "passed": False,
            "http_codes": "ERROR",
            "execution_ids": "-",
            "details": str(exc),
        })
        print(f"  [FAIL] {exc}", flush=True)

    # ------------------------------------------------------------------
    # SCENARIO 6: Artificially Expired locked_processing Row Rescued by Watchdog
    # ------------------------------------------------------------------
    s6_name = "Scenario 6: Stalled locked_processing Row Rescued by Watchdog"
    print(f"\n[RUN] {s6_name}", flush=True)
    try:
        mock_reset()
        mock_set_mode(mode="200")
        stalled_key = f"p05-s6-stalled-{run_id}"
        stalled_payload = {
            "idempotency_key": stalled_key,
            "event_type": "shipment.dispatched",
            "customer_id": "cust_stalled_06",
            "amount_usd": 42.00,
        }
        stalled_json = canonical_json(stalled_payload).replace("'", "''")
        stalled_sha = hashlib.sha256(stalled_json.encode("utf-8")).hexdigest()

        inserted_id_str = psql_exec(
            "INSERT INTO proj05_dlq.webhook_outbox ("
            "idempotency_key, source_system, event_type, target_url, payload, payload_sha256, "
            "amount_usd, status, attempt_count, max_attempts, locked_at, locked_by_execution_id"
            ") VALUES ("
            f"'{stalled_key}', 'crash-sim', 'shipment.dispatched', "
            "'http://proj05-mock-downstream:8105/deliver', "
            f"'{stalled_json}'::jsonb, '{stalled_sha}', 42.00, 'locked_processing', 1, 5, "
            "NOW() - INTERVAL '10 minutes', 'crashed-worker-999'"
            ") RETURNING id;"
        )
        stalled_outbox_id = int(inserted_id_str.splitlines()[0].strip())

        st_wd, body_wd, _ = http_request_json("POST", f"{N8N_BASE_URL}/webhook/p05/watchdog", {})
        assert st_wd == 200 and body_wd.get("ok") is True, f"Watchdog failed: {st_wd} {body_wd}"
        assert int(body_wd.get("rescued_count", 0)) >= 1, f"Expected rescued_count>=1: {body_wd}"
        assert stalled_outbox_id in [int(x) for x in body_wd.get("rescued_outbox_ids", [])], f"Row not rescued: {body_wd}"

        row_rescued = poll_outbox_row(stalled_key, lambda r: r.get("status") == "completed", timeout_sec=15)
        assert int(row_rescued["last_http_status"]) == 200
        assert int(row_rescued["attempt_count"]) == 2  # 1 original crashed attempt + 1 rescued delivery

        deliveries_s6 = [d for d in mock_get_deliveries()["deliveries"] if d.get("idempotency_key") == stalled_key]
        assert len(deliveries_s6) == 1 and deliveries_s6[0]["http_status"] == 200

        sink_msgs = get_p05_sink_messages()
        wd_alerts = [
            m for m in sink_msgs
            if isinstance(m.get("body"), dict)
            and m["body"].get("event") == "stalled_workers_rescued"
            and stalled_outbox_id in [int(x) for x in (m["body"].get("rescued_outbox_ids") or []) if x is not None]
        ]
        assert len(wd_alerts) >= 1, f"Expected watchdog rescue event in mock-sink for outbox_id={stalled_outbox_id}"

        results.append({
            "scenario": s6_name,
            "passed": True,
            "http_codes": "200 watchdog -> 200 downstream",
            "execution_ids": str(body_wd.get("execution_id", "")),
            "details": (
                f"outbox_id={stalled_outbox_id} (locked_at=NOW()-10m > 120s TTL) rescued, "
                f"transition=locked_processing->retry_scheduled->completed, mock_sink_rescue_event=1"
            ),
        })
        print(f"  [PASS] Stalled outbox_id={stalled_outbox_id} rescued and delivered 200", flush=True)
    except Exception as exc:
        results.append({
            "scenario": s6_name,
            "passed": False,
            "http_codes": "ERROR",
            "execution_ids": "-",
            "details": str(exc),
        })
        print(f"  [FAIL] {exc}", flush=True)

    # Fetch real n8n executions recorded during this test run
    live_execs = fetch_recent_n8n_executions(started_at_iso)
    passed_count = sum(1 for r in results if r["passed"])
    total_count = len(results)

    # Write tests/TEST_REPORT.md
    lines = [
        "# Project 05 — End-to-End Verification Test Report",
        "",
        f"**Run ID:** `{run_id}`  ",
        f"**Executed At:** `{utc_now_iso()}`  ",
        f"**Target n8n Instance:** `{N8N_BASE_URL}` (local self-hosted n8n CE)  ",
        f"**Mock Downstream Sidecar:** `{MOCK_DOWNSTREAM_URL}` (`proj05-mock-downstream`)  ",
        f"**Database Schema:** `proj05_dlq` (`n8n_portfolio`)  ",
        f"**Overall Result:** **{passed_count}/{total_count} PASSED**",
        "",
        "---",
        "",
        "## Scenario Results Matrix",
        "",
        "| # | Scenario | Status | HTTP Responses | Live n8n Execution ID(s) | Verified Postgres & Downstream Proof |",
        "| :--- | :--- | :---: | :--- | :--- | :--- |",
    ]
    for idx, r in enumerate(results, start=1):
        badge = "PASS" if r["passed"] else "FAIL"
        lines.append(
            f"| {idx} | {r['scenario']} | **{badge}** | `{r['http_codes']}` | `{r['execution_ids']}` | {r['details']} |"
        )

    lines.extend([
        "",
        "---",
        "",
        "## Live n8n Execution Audit Log (`n8n_app.execution_entity`)",
        "",
        f"Captured **{len(live_execs)}** real n8n workflow executions across the 4 published workflows during this run:",
        "",
        "| Execution ID | Workflow ID | Workflow Name | Status | Started At |",
        "| :--- | :--- | :--- | :---: | :--- |",
    ])
    for ex in live_execs[:25]:
        lines.append(
            f"| `{ex.get('execution_id')}` | `{ex.get('workflow_id')}` | {ex.get('workflow_name')} | `{ex.get('status')}` | `{ex.get('started_at')}` |"
        )

    lines.append("")
    REPORT_PATH.write_text("\n".join(lines), encoding="utf-8")
    print(f"\n=== Report written to {REPORT_PATH} ({passed_count}/{total_count} PASSED) ===", flush=True)
    return 0 if passed_count == total_count else 1


if __name__ == "__main__":
    sys.exit(run_all_tests())
