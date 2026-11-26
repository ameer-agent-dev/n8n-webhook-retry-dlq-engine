-- Project 05: Idempotent Seed Data for Local Inspection & Demo
-- Uses 'seed-p05-*' keys so automated E2E tests (which use run-scoped UUID keys) never collide.

INSERT INTO proj05_dlq.webhook_outbox (
    idempotency_key,
    source_system,
    event_type,
    target_url,
    payload,
    payload_sha256,
    amount_usd,
    status,
    attempt_count,
    max_attempts,
    last_http_status,
    completed_at
)
VALUES (
    'seed-p05-completed-order-001',
    'stripe-mock',
    'invoice.payment_succeeded',
    'http://proj05-mock-downstream:8105/deliver',
    '{"idempotency_key":"seed-p05-completed-order-001","event_type":"invoice.payment_succeeded","customer_id":"cust_seed_001","amount_usd":149.99}'::jsonb,
    '7b1f0985c6b0d5d4e9a628d00178a944a3a7c87e644cf310834a546952520f2a',
    149.99,
    'completed',
    1,
    5,
    200,
    NOW() - INTERVAL '1 hour'
)
ON CONFLICT (idempotency_key) DO NOTHING;

INSERT INTO proj05_dlq.webhook_outbox (
    idempotency_key,
    source_system,
    event_type,
    target_url,
    payload,
    payload_sha256,
    amount_usd,
    status,
    attempt_count,
    max_attempts,
    last_http_status,
    last_error,
    last_response
)
VALUES (
    'seed-p05-dlq-missing-customer-002',
    'shopify-mock',
    'order.created',
    'http://proj05-mock-downstream:8105/deliver',
    '{"idempotency_key":"seed-p05-dlq-missing-customer-002","event_type":"order.created","amount_usd":89.50,"notes":"Missing customer_id for HITL patch demo"}'::jsonb,
    '9a21f4cb1f1b73f01105677f2f0d92c437b6bc7b4d3e3ad86d57cb951313a188',
    89.50,
    'dlq_dead',
    1,
    5,
    400,
    'Field ''customer_id'' is required',
    '{"ok":false,"error":"missing_required_field","field":"customer_id"}'::jsonb
)
ON CONFLICT (idempotency_key) DO NOTHING;

INSERT INTO proj05_dlq.dlq_events (
    outbox_id,
    idempotency_key,
    error_class,
    http_status,
    error_message,
    failed_payload,
    failed_workflow_name,
    resolved
)
SELECT
    o.id,
    o.idempotency_key,
    'permanent_4xx',
    400,
    'Field ''customer_id'' is required',
    o.payload,
    'Classify Errors and Schedule Backoff',
    FALSE
FROM proj05_dlq.webhook_outbox o
WHERE o.idempotency_key = 'seed-p05-dlq-missing-customer-002'
  AND NOT EXISTS (
      SELECT 1 FROM proj05_dlq.dlq_events d WHERE d.outbox_id = o.id
  );
