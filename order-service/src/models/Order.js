/**
 * order-service/src/models/Order.js
 *
 * Database query functions for the `orders` table.
 * Every function uses parameterised statements — no string interpolation.
 * Controllers call these functions; raw SQL never appears outside this module.
 * totalPrice is always computed here so callers cannot pass a wrong value.
 */
'use strict';

const { query } = require('../db/connection');

/**
 * Creates a new order row in the database.
 *
 * Idempotency: if a row with the same `idempotency_key` already exists it is
 * returned immediately without inserting a duplicate. This makes POST /orders
 * safe to retry after a network timeout — the client gets the original order
 * back with a 201, and no side-effects are repeated downstream.
 *
 * `totalPrice` is calculated inside this function so the caller only needs to
 * supply the unit economics.
 *
 * @param {Object} params
 * @param {string} params.userId          - ID of the user placing the order.
 * @param {string} params.productId       - Catalogue ID of the product.
 * @param {string} params.productName     - Human-readable product name.
 * @param {number} params.quantity        - Number of units ordered (must be > 0).
 * @param {number} params.unitPrice       - Price per unit in decimal form.
 * @param {string} [params.idempotencyKey] - Optional deduplication key.
 * @returns {Promise<Object>} The inserted (or pre-existing) order row.
 */
async function createOrder({ userId, productId, productName, quantity, unitPrice, idempotencyKey }) {
  if (idempotencyKey) {
    const existing = await query(
      'SELECT * FROM orders WHERE idempotency_key = $1',
      [idempotencyKey],
    );
    if (existing.rows.length > 0) {
      return existing.rows[0];
    }
  }

  const totalPrice = quantity * unitPrice;

  const result = await query(
    `INSERT INTO orders
       (user_id, product_id, product_name, quantity, unit_price, total_price,
        status, idempotency_key)
     VALUES ($1, $2, $3, $4, $5, $6, 'RECEIVED', $7)
     RETURNING *`,
    [userId, productId, productName, quantity, unitPrice, totalPrice, idempotencyKey || null],
  );

  return result.rows[0];
}

/**
 * Retrieves a single order by its UUID primary key.
 *
 * @param {string} id - UUID of the order to fetch.
 * @returns {Promise<Object|null>} The order row, or null if not found.
 */
async function getOrderById(id) {
  const result = await query('SELECT * FROM orders WHERE id = $1', [id]);
  return result.rows[0] || null;
}

/**
 * Retrieves all orders belonging to a specific user, newest first.
 *
 * @param {string} userId - The user whose orders to retrieve.
 * @returns {Promise<Object[]>} Array of order rows (may be empty).
 */
async function getOrdersByUserId(userId) {
  const result = await query(
    'SELECT * FROM orders WHERE user_id = $1 ORDER BY created_at DESC',
    [userId],
  );
  return result.rows;
}

/**
 * Retrieves every order in the system, newest first.
 * Intended for admin use only — callers are responsible for access control.
 *
 * @returns {Promise<Object[]>} All order rows.
 */
async function getAllOrders() {
  const result = await query('SELECT * FROM orders ORDER BY created_at DESC');
  return result.rows;
}

/**
 * Updates the status of an order and refreshes its `updated_at` timestamp.
 * Used both by controllers (initial VALIDATED transition) and by the saga
 * consumer (subsequent saga state transitions).
 *
 * @param {string} id     - UUID of the order to update.
 * @param {string} status - New status value (e.g. 'VALIDATED', 'FULFILLED').
 * @returns {Promise<Object|null>} The updated order row, or null if not found.
 */
async function updateOrderStatus(id, status) {
  const result = await query(
    `UPDATE orders
        SET status = $1, updated_at = now()
      WHERE id = $2
      RETURNING *`,
    [status, id],
  );
  return result.rows[0] || null;
}

module.exports = { createOrder, getOrderById, getOrdersByUserId, getAllOrders, updateOrderStatus };
