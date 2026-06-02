/**
 * inventory-service/src/models/Inventory.js
 *
 * Database query functions for the `products` and `inventory_reservations` tables.
 * All queries use parameterised statements. The two mutation functions
 * (reserveStock, releaseStock) run inside explicit PostgreSQL transactions and
 * use optimistic locking on the `version` column to prevent double-reservation
 * under concurrent requests without resorting to pessimistic table-level locks.
 *
 * Optimistic locking strategy (reserveStock):
 *   1. SELECT … FOR UPDATE acquires a row-level lock so only one transaction at a
 *      time can read and then update the same product row.
 *   2. The UPDATE's WHERE clause includes `AND version = currentVersion`. If a
 *      second concurrent transaction already committed an increment, this
 *      transaction's UPDATE affects 0 rows — we ROLLBACK and throw
 *      'Optimistic lock conflict' so the caller (the Kafka consumer) can
 *      republish or cancel the order.
 */
'use strict';

const { pool, query } = require('../db/connection');

/**
 * Retrieves the full product row for a given catalogue product ID.
 * Returns null when the product does not exist in the database.
 *
 * @param {string} productId - Catalogue product ID (e.g. 'PROD-001').
 * @returns {Promise<Object|null>} The products row, or null if not found.
 */
async function getProductStock(productId) {
  const result = await query(
    'SELECT * FROM products WHERE product_id = $1',
    [productId],
  );
  return result.rows[0] || null;
}

/**
 * Returns all product rows ordered alphabetically by product name.
 * Used by the HTTP list endpoint and for admin dashboards.
 *
 * @returns {Promise<Object[]>} Array of all products rows.
 */
async function getAllProducts() {
  const result = await query(
    'SELECT * FROM products ORDER BY product_name ASC',
  );
  return result.rows;
}

/**
 * Reserves stock for an order inside a serialisable PostgreSQL transaction.
 *
 * Steps:
 *   1. BEGIN
 *   2. SELECT … FOR UPDATE — acquires a row-level lock on the product row,
 *      preventing concurrent reservation transactions from reading stale data.
 *   3. Compute available = stock_quantity - reserved_quantity.
 *      ROLLBACK + throw 'Insufficient stock' if available < quantity.
 *   4. UPDATE reserved_quantity and version WHERE version = currentVersion.
 *      If rowCount === 0 a concurrent transaction already changed the version:
 *      ROLLBACK + throw 'Optimistic lock conflict'.
 *   5. INSERT an RESERVED row into inventory_reservations for the audit log.
 *   6. COMMIT — return the updated product row.
 *
 * @param {string} productId - Catalogue product ID.
 * @param {string} orderId   - UUID of the order being reserved for.
 * @param {number} quantity  - Number of units to reserve.
 * @returns {Promise<Object>} The updated products row after reservation.
 * @throws {Error} 'Insufficient stock' | 'Optimistic lock conflict' | 'Product not found'
 */
async function reserveStock(productId, orderId, quantity) {
  const client = await pool.connect();

  try {
    await client.query('BEGIN');

    const { rows } = await client.query(
      'SELECT * FROM products WHERE product_id = $1 FOR UPDATE',
      [productId],
    );

    if (rows.length === 0) {
      await client.query('ROLLBACK');
      throw new Error(`Product not found: ${productId}`);
    }

    const product   = rows[0];
    const available = product.stock_quantity - product.reserved_quantity;

    if (available < quantity) {
      await client.query('ROLLBACK');
      throw new Error('Insufficient stock');
    }

    const updateResult = await client.query(
      `UPDATE products
          SET reserved_quantity = reserved_quantity + $1,
              version           = version + 1,
              updated_at        = now()
        WHERE product_id = $2
          AND version    = $3
        RETURNING *`,
      [quantity, productId, product.version],
    );

    if (updateResult.rowCount === 0) {
      await client.query('ROLLBACK');
      throw new Error('Optimistic lock conflict');
    }

    await client.query(
      `INSERT INTO inventory_reservations (order_id, product_id, quantity, status)
       VALUES ($1, $2, $3, 'RESERVED')`,
      [orderId, productId, quantity],
    );

    await client.query('COMMIT');
    return updateResult.rows[0];
  } catch (err) {
    // Rollback on any unhandled error (e.g. network failure mid-transaction)
    try { await client.query('ROLLBACK'); } catch (_) { /* already rolled back */ }
    throw err;
  } finally {
    client.release();
  }
}

/**
 * Releases a previous stock reservation back to available inventory.
 * Called when the payment saga fails and the order is being cancelled.
 *
 * Steps:
 *   1. BEGIN
 *   2. Decrement reserved_quantity and increment version on the product row.
 *   3. Mark the inventory_reservations row as RELEASED for audit purposes.
 *   4. COMMIT
 *
 * @param {string} productId - Catalogue product ID whose reservation to release.
 * @param {string} orderId   - UUID of the order whose reservation is being released.
 * @param {number} quantity  - Units to release back to available stock.
 * @returns {Promise<void>}
 * @throws {Error} Rethrows any PostgreSQL error after rolling back.
 */
async function releaseStock(productId, orderId, quantity) {
  const client = await pool.connect();

  try {
    await client.query('BEGIN');

    await client.query(
      `UPDATE products
          SET reserved_quantity = reserved_quantity - $1,
              version           = version + 1,
              updated_at        = now()
        WHERE product_id = $2`,
      [quantity, productId],
    );

    await client.query(
      `UPDATE inventory_reservations
          SET status = 'RELEASED'
        WHERE order_id = $1`,
      [orderId],
    );

    await client.query('COMMIT');
  } catch (err) {
    try { await client.query('ROLLBACK'); } catch (_) { /* already rolled back */ }
    throw err;
  } finally {
    client.release();
  }
}

module.exports = { getProductStock, getAllProducts, reserveStock, releaseStock };
