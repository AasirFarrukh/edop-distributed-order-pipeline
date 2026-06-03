-- inventory-service/src/db/migrations/003_add_unit_price.sql
--
-- Adds the unit_price column to the products table and back-fills prices for
-- the five seed products. Safe to re-run: the ALTER uses IF NOT EXISTS and the
-- UPDATE is idempotent (setting the same value twice is harmless).

ALTER TABLE products
  ADD COLUMN IF NOT EXISTS unit_price DECIMAL(10,2) NOT NULL DEFAULT 0.00;

UPDATE products SET unit_price = 999.99 WHERE product_id = 'PROD-001';
UPDATE products SET unit_price = 599.99 WHERE product_id = 'PROD-002';
UPDATE products SET unit_price = 149.99 WHERE product_id = 'PROD-003';
UPDATE products SET unit_price =  89.99 WHERE product_id = 'PROD-004';
UPDATE products SET unit_price = 399.99 WHERE product_id = 'PROD-005';
