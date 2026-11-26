#!/usr/bin/env python3
"""
Configurable Local Chaos / Mock Downstream Target for Project 05
(`n8n-05-webhook-idempotency-dlq-replay`).

100% Python 3.12 standard library (zero pip dependencies).
Runs on port 8105 inside Docker (`proj05-mock-downstream:8105`) and on localhost (`127.0.0.1:8105`).

Endpoints:
  GET  /health            -> 200 {"status": "ok"}
  POST /admin/mode        -> Configure mode ("200"|"400"|"429"|"503"|"sequence"),
                             retry_after (int), sequence (list[int]), require_field (str|None)
  POST /admin/reset       -> Clear recorded deliveries and reset mode to "200"
  GET  /admin/deliveries  -> Inspect recorded delivery attempts & current chaos config
  POST /deliver           -> Simulated downstream webhook receiver
"""

from __future__ import annotations

import datetime
import json
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any


LOCK = threading.Lock()

STATE: dict[str, Any] = {
    "mode": "200",
    "fallback_mode": "200",
    "retry_after": 2,
    "sequence": [],
    "require_field": None,
    "deliveries": [],
}


def utc_now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def reset_state() -> None:
    with LOCK:
        STATE["mode"] = "200"
        STATE["fallback_mode"] = "200"
        STATE["retry_after"] = 2
        STATE["sequence"] = []
        STATE["require_field"] = None
        STATE["deliveries"] = []


class MockDownstreamHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args: Any) -> None:
        print(f"[{utc_now_iso()}] {self.address_string()} - {fmt % args}", flush=True)

    def _read_json_body(self) -> Any:
        length = int(self.headers.get("Content-Length", "0") or "0")
        if length <= 0:
            return {}
        raw = self.rfile.read(length)
        if not raw:
            return {}
        try:
            return json.loads(raw.decode("utf-8"))
        except Exception:
            return {"_raw": raw.decode("utf-8", errors="replace")}

    def _send_json(
        self,
        status_code: int,
        payload: dict[str, Any],
        extra_headers: dict[str, str] | None = None,
    ) -> None:
        encoded = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(encoded)))
        self.send_header("Connection", "close")
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, v)
        self.end_headers()
        self.wfile.write(encoded)

    def do_GET(self) -> None:
        path = self.path.split("?", 1)[0]
        if path == "/health":
            self._send_json(
                200,
                {
                    "status": "ok",
                    "service": "proj05-mock-downstream",
                    "port": int(os.environ.get("MOCK_DOWNSTREAM_PORT", "8105")),
                    "timestamp": utc_now_iso(),
                },
            )
            return

        if path == "/admin/deliveries":
            with LOCK:
                deliveries = list(STATE["deliveries"])
                successful = [d for d in deliveries if 200 <= int(d["http_status"]) < 300]
                snapshot = {
                    "ok": True,
                    "count": len(deliveries),
                    "successful_count": len(successful),
                    "deliveries": deliveries,
                    "config": {
                        "mode": STATE["mode"],
                        "fallback_mode": STATE["fallback_mode"],
                        "retry_after": STATE["retry_after"],
                        "remaining_sequence": list(STATE["sequence"]),
                        "require_field": STATE["require_field"],
                    },
                }
            self._send_json(200, snapshot)
            return

        self._send_json(404, {"ok": False, "error": "not_found", "path": path})

    def do_POST(self) -> None:
        path = self.path.split("?", 1)[0]
        body = self._read_json_body()

        if path == "/admin/reset":
            reset_state()
            self._send_json(200, {"ok": True, "reset": True, "timestamp": utc_now_iso()})
            return

        if path == "/admin/mode":
            if not isinstance(body, dict):
                self._send_json(400, {"ok": False, "error": "invalid_json_object"})
                return
            with LOCK:
                if "mode" in body:
                    STATE["mode"] = str(body["mode"])
                if "fallback_mode" in body:
                    STATE["fallback_mode"] = str(body["fallback_mode"])
                if "retry_after" in body and body["retry_after"] is not None:
                    STATE["retry_after"] = max(1, int(body["retry_after"]))
                if "sequence" in body and isinstance(body["sequence"], list):
                    STATE["sequence"] = [int(x) for x in body["sequence"]]
                if "require_field" in body:
                    val = body["require_field"]
                    STATE["require_field"] = str(val) if val not in (None, "") else None
                cfg = {
                    "mode": STATE["mode"],
                    "fallback_mode": STATE["fallback_mode"],
                    "retry_after": STATE["retry_after"],
                    "sequence": list(STATE["sequence"]),
                    "require_field": STATE["require_field"],
                }
            self._send_json(200, {"ok": True, "config": cfg})
            return

        if path == "/deliver":
            outbox_id = self.headers.get("X-Outbox-Id", "")
            idem_key = self.headers.get("X-Idempotency-Key", "")
            attempt_hdr = self.headers.get("X-Attempt-Count", "")
            received_at = utc_now_iso()

            with LOCK:
                req_field = STATE["require_field"]
                retry_after = int(STATE["retry_after"])
                mode = str(STATE["mode"])
                fallback_mode = str(STATE["fallback_mode"])

                # 1. Optional schema field validation (enables Scenario 5: 400 -> DLQ -> HITL Patch -> 200)
                missing_field = False
                if req_field:
                    if not isinstance(body, dict):
                        missing_field = True
                    else:
                        val = body.get(req_field)
                        if val is None or (isinstance(val, str) and not val.strip()):
                            missing_field = True

                if missing_field:
                    status_code = 400
                    resp_payload = {
                        "ok": False,
                        "error": "missing_required_field",
                        "field": req_field,
                        "message": f"Required field '{req_field}' is missing or empty",
                        "outbox_id": outbox_id,
                        "idempotency_key": idem_key,
                    }
                    extra_headers: dict[str, str] = {}
                else:
                    if mode == "sequence":
                        if STATE["sequence"]:
                            status_code = int(STATE["sequence"].pop(0))
                        else:
                            status_code = int(fallback_mode) if fallback_mode.isdigit() else 200
                    elif mode.isdigit():
                        status_code = int(mode)
                    else:
                        status_code = 200

                    extra_headers = {}
                    if status_code == 429:
                        extra_headers["Retry-After"] = str(retry_after)
                        resp_payload = {
                            "ok": False,
                            "error": "rate_limited",
                            "message": f"Downstream rate limit exceeded; retry after {retry_after}s",
                            "retry_after": retry_after,
                            "outbox_id": outbox_id,
                            "idempotency_key": idem_key,
                        }
                    elif status_code == 503:
                        resp_payload = {
                            "ok": False,
                            "error": "service_unavailable",
                            "message": "Simulated downstream 503 temporary outage",
                            "outbox_id": outbox_id,
                            "idempotency_key": idem_key,
                        }
                    elif 400 <= status_code < 500:
                        resp_payload = {
                            "ok": False,
                            "error": "bad_request",
                            "message": f"Simulated permanent downstream HTTP {status_code} rejection",
                            "outbox_id": outbox_id,
                            "idempotency_key": idem_key,
                        }
                    else:
                        resp_payload = {
                            "ok": True,
                            "delivered": True,
                            "outbox_id": outbox_id,
                            "idempotency_key": idem_key,
                            "received_at": received_at,
                        }

                record = {
                    "index": len(STATE["deliveries"]) + 1,
                    "http_status": status_code,
                    "outbox_id": outbox_id,
                    "idempotency_key": idem_key,
                    "attempt_count": attempt_hdr,
                    "payload": body,
                    "received_at": received_at,
                }
                STATE["deliveries"].append(record)

            self._send_json(status_code, resp_payload, extra_headers=extra_headers)
            return

        self._send_json(404, {"ok": False, "error": "not_found", "path": path})


def main() -> None:
    host = os.environ.get("MOCK_DOWNSTREAM_HOST", "0.0.0.0")
    port = int(os.environ.get("MOCK_DOWNSTREAM_PORT", "8105"))
    server = ThreadingHTTPServer((host, port), MockDownstreamHandler)
    print(f"[{utc_now_iso()}] proj05-mock-downstream listening on {host}:{port}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
