-- payment-service/src/db/migrations/001_create_payments.sql
--
-- Creates the `payments` table, which records every payment attempt made for
-- an order. Each order can have at most one payment record (enforced by the
-- UNIQUE constraint on `order_id`); retries within the saga are tracked via
-- `attempt_count` rather than separate rows, keeping the history consolidated.
-- `last_error` stores the most recent failure message to aid debugging and
-- customer support without requiring a separate error-log table.
-- `status` values follow the saga state machine:
--   PENDING → PROCESSING → SUCCEEDED | FAILED

CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS payments (
  id            UUID          PRIMARY KEY DEFAULT gen_random_uuid(),
  order_id      VARCHAR       NOT NULL UNIQUE,
  amount        DECIMAL(10,2) NOT NULL,
  status        VARCHAR       NOT NULL,
  attempt_count INTEGER       NOT NULL DEFAULT 0,
  last_error    TEXT,
  created_at    TIMESTAMPTZ   NOT NULL DEFAULT now(),
  updated_at    TIMESTAMPTZ   NOT NULL DEFAULT now()
);
