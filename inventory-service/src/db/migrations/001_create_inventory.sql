-- inventory-service/src/db/migrations/001_create_inventory.sql
--
-- Creates two tables:
--
-- `products` — the authoritative stock ledger. `stock_quantity` is the total
-- units owned; `reserved_quantity` tracks stock held for in-flight orders so
-- that available stock is always (stock_quantity - reserved_quantity). The
-- `version` column enables optimistic locking: every UPDATE must read the
-- current version and include it in its WHERE clause, so two concurrent
-- reservation attempts on the same row cannot both succeed silently.
--
-- `inventory_reservations` — an immutable audit log of every reservation and
-- rollback event. It is used by the reconciliation script to detect orphaned
-- reservations (reserved but never released or fulfilled) and is also the
-- source of truth for idempotent consumer logic (re-processing an already-seen
-- order_id is safe because the record already exists).

CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS products (
  id                UUID           PRIMARY KEY DEFAULT gen_random_uuid(),
  product_id        VARCHAR        NOT NULL UNIQUE,
  product_name      VARCHAR        NOT NULL,
  unit_price        DECIMAL(10,2)  NOT NULL DEFAULT 0.00,
  stock_quantity    INTEGER        NOT NULL CHECK (stock_quantity >= 0),
  reserved_quantity INTEGER        NOT NULL DEFAULT 0,
  version           INTEGER        NOT NULL DEFAULT 1,
  updated_at        TIMESTAMPTZ    NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS inventory_reservations (
  id         UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
  order_id   VARCHAR     NOT NULL,
  product_id VARCHAR     NOT NULL,
  quantity   INTEGER     NOT NULL,
  status     VARCHAR     NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
