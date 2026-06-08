/**
 * inventory-service/src/models/Inventory.js
 *
 * Database query functions for the `products` and `inventory_reservations` tables.
 * All queries use parameterised statements. The three mutation functions use
 * explicit PostgreSQL transactions and optimistic locking on the `version` column.
 *
 * Stock column semantics:
 *   stock_quantity    — units physically available to sell. Decremented when a
 *                       reservation is made; only restored on payment failure.
 *                       After a fulfilled order it stays at the reduced value
 *                       because the goods have been shipped.
 *   reserved_quantity — in-flight reservation tracker. Incremented on reservation,
 *                       decremented on both fulfilment and rollback. Used to
 *                       calculate how much to restore to stock_quantity on rollback.
 *   available         — stock_quantity (the authoritative available count).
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
 *   3. Check stock_quantity >= quantity (stock_quantity IS the available count).
 *      ROLLBACK + throw 'Insufficient stock' if not enough units.
 *   4. UPDATE: decrement stock_quantity, increment reserved_quantity, bump version.
 *      WHERE version = currentVersion — if rowCount === 0 a concurrent transaction
 *      already changed the row; ROLLBACK + throw 'Optimistic lock conflict'.
 *   5. INSERT a RESERVED row into inventory_reservations for the audit log.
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

    const product = rows[0];

    // stock_quantity IS the available count — it decrements on every reservation.
    if (product.stock_quantity < quantity) {
      await client.query('ROLLBACK');
      throw new Error('Insufficient stock');
    }

    const updateResult = await client.query(
      `UPDATE products
          SET stock_quantity     = stock_quantity     - $1,
              reserved_quantity  = reserved_quantity  + $1,
              version            = version + 1,
              updated_at         = now()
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
    try { await client.query('ROLLBACK'); } catch (_) { /* already rolled back */ }
    throw err;
  } finally {
    client.release();
  }
}

/**
 * Clears a stock reservation after a successful payment and order fulfilment.
 *
 * Called by the Inventory Service when it consumes an `order.fulfilled` event.
 * The goods have been sold and shipped — stock_quantity must NOT be restored
 * because those units are permanently gone. Only reserved_quantity is
 * decremented to close the in-flight tracking entry.
 *
 * SQL executed (inside a single transaction):
 *
 *   UPDATE products
 *      SET reserved_quantity = reserved_quantity - $quantity,
 *          version           = version + 1,
 *          updated_at        = now()
 *    WHERE product_id = $productId
 *
 *   UPDATE inventory_reservations
 *      SET status = 'RELEASED'
 *    WHERE order_id = $orderId
 *
 * @param {string} productId - Catalogue product ID.
 * @param {string} orderId   - UUID of the fulfilled order.
 * @param {number} quantity  - Units that were reserved for this order.
 * @returns {Promise<void>}
 * @throws {Error} Rethrows any PostgreSQL error after rolling back.
 */
async function releaseStockOnFulfillment(productId, orderId, quantity) {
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

/**
 * Restores stock and clears a reservation after a payment failure and saga rollback.
 *
 * Called by the Inventory Service when it consumes an `order.inventory.rollback`
 * event. The payment was never charged — the goods must go back on the shelf so
 * the next customer can order them. Both stock_quantity and reserved_quantity
 * are updated atomically to keep them consistent.
 *
 * SQL executed (inside a single transaction):
 *
 *   UPDATE products
 *      SET stock_quantity    = stock_quantity    + $quantity,
 *          reserved_quantity = reserved_quantity - $quantity,
 *          version           = version + 1,
 *          updated_at        = now()
 *    WHERE product_id = $productId
 *
 *   UPDATE inventory_reservations
 *      SET status = 'RELEASED'
 *    WHERE order_id = $orderId
 *
 * @param {string} productId - Catalogue product ID.
 * @param {string} orderId   - UUID of the order being rolled back.
 * @param {number} quantity  - Units to return to available stock.
 * @returns {Promise<void>}
 * @throws {Error} Rethrows any PostgreSQL error after rolling back.
 */
async function releaseStockOnRollback(productId, orderId, quantity) {
  const client = await pool.connect();

  try {
    await client.query('BEGIN');

    await client.query(
      `UPDATE products
          SET stock_quantity    = stock_quantity    + $1,
              reserved_quantity = reserved_quantity - $1,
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

module.exports = {
  getProductStock,
  getAllProducts,
  reserveStock,
  releaseStockOnFulfillment,
  releaseStockOnRollback,
};
