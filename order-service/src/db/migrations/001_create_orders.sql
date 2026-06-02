-- order-service/src/db/migrations/001_create_orders.sql
--
-- Creates the `orders` table, which is the system of record for every order
-- placed through EDOP. Each row represents one order and its current saga
-- status (RECEIVED → INVENTORY_RESERVED → PAYMENT_PROCESSING → FULFILLED or
-- CANCELLED). The `idempotency_key` column prevents duplicate order submissions
-- from client retries. Indexes on `status` and `user_id` support the two most
-- common query patterns: admin dashboards filtered by status and per-user
-- order history pages.

CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS orders (
  id              UUID          PRIMARY KEY DEFAULT gen_random_uuid(),
  user_id         VARCHAR       NOT NULL,
  product_id      VARCHAR       NOT NULL,
  product_name    VARCHAR       NOT NULL,
  quantity        INTEGER       NOT NULL CHECK (quantity > 0),
  unit_price      DECIMAL(10,2) NOT NULL,
  total_price     DECIMAL(10,2) NOT NULL,
  status          VARCHAR       NOT NULL DEFAULT 'RECEIVED',
  idempotency_key VARCHAR       UNIQUE,
  created_at      TIMESTAMPTZ   NOT NULL DEFAULT now(),
  updated_at      TIMESTAMPTZ   NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_orders_status  ON orders (status);
CREATE INDEX IF NOT EXISTS idx_orders_user_id ON orders (user_id);
