-- inventory-service/src/db/migrations/002_seed_inventory.sql
--
-- Seeds the `products` table with five representative products for development
-- and integration testing. Stock quantities are set between 50 and 100 units,
-- all reservations start at 0, and all rows start at version 1.
-- ON CONFLICT DO NOTHING makes this script idempotent — safe to re-run
-- without creating duplicates or overwriting live stock changes.

INSERT INTO products (product_id, product_name, stock_quantity, reserved_quantity, version)
VALUES
  ('PROD-001', 'Laptop',               100, 0, 1),
  ('PROD-002', 'Smartphone',            80, 0, 1),
  ('PROD-003', 'Headphones',            75, 0, 1),
  ('PROD-004', 'Mechanical Keyboard',   60, 0, 1),
  ('PROD-005', 'Monitor',               50, 0, 1)
ON CONFLICT (product_id) DO NOTHING;
