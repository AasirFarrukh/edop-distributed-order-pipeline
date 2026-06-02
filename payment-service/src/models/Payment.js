/**
 * payment-service/src/models/Payment.js
 *
 * Database query functions for the `payments` table.
 * All queries use parameterised statements. Each order can have at most one
 * payment record (enforced by the UNIQUE constraint on order_id); multiple
 * charge attempts within the same saga step are tracked via `attempt_count`
 * rather than separate rows so the history stays consolidated.
 *
 * Status values follow the saga state machine:
 *   PENDING → (each attemptPayment call increments attempt_count via
 *              incrementAttemptCount) → SUCCESS | FAILED
 */
'use strict';

const { query } = require('../db/connection');

/**
 * Inserts a new payment row in PENDING state.
 * Called at the start of every payment saga step, before any charge is attempted.
 * The UNIQUE constraint on order_id means re-processing the same
 * order.inventory.reserved event (at-least-once delivery) will throw a duplicate
 * key error, which the consumer should catch and treat as already-processed.
 *
 * @param {Object} params
 * @param {string} params.orderId - UUID of the order being charged.
 * @param {number} params.amount  - Total charge amount in decimal form.
 * @returns {Promise<Object>} The newly created payment row.
 */
async function createPayment({ orderId, amount }) {
  const result = await query(
    `INSERT INTO payments (order_id, amount, status, attempt_count)
     VALUES ($1, $2, 'PENDING', 0)
     RETURNING *`,
    [orderId, amount],
  );
  return result.rows[0];
}

/**
 * Updates the status, last_error, and updated_at timestamp for a payment row.
 * Called once after the full retry sequence completes — either with 'SUCCESS'
 * (on any successful attempt) or 'FAILED' (when all attempts are exhausted).
 *
 * @param {string}      orderId   - UUID of the order whose payment to update.
 * @param {string}      status    - New status: 'SUCCESS' or 'FAILED'.
 * @param {string|null} [lastError=null] - Error message from the last failed attempt,
 *   or null on success.
 * @returns {Promise<Object|null>} The updated payment row, or null if not found.
 */
async function updatePaymentStatus(orderId, status, lastError = null) {
  const result = await query(
    `UPDATE payments
        SET status     = $1,
            last_error = $2,
            updated_at = now()
      WHERE order_id = $3
      RETURNING *`,
    [status, lastError, orderId],
  );
  return result.rows[0] || null;
}

/**
 * Atomically increments the attempt_count for a payment row.
 * Called inside `attemptPayment()` at the start of each charge attempt so the
 * counter accurately reflects how many times the processor was contacted,
 * regardless of success or failure.
 *
 * @param {string} orderId - UUID of the order whose attempt count to increment.
 * @returns {Promise<Object|null>} The updated payment row, or null if not found.
 */
async function incrementAttemptCount(orderId) {
  const result = await query(
    `UPDATE payments
        SET attempt_count = attempt_count + 1,
            updated_at    = now()
      WHERE order_id = $1
      RETURNING *`,
    [orderId],
  );
  return result.rows[0] || null;
}

/**
 * Retrieves the payment record for a given order.
 * Used by status-query HTTP endpoints and for idempotency checks.
 *
 * @param {string} orderId - UUID of the order to look up.
 * @returns {Promise<Object|null>} The payment row, or null if none exists yet.
 */
async function getPaymentByOrderId(orderId) {
  const result = await query(
    'SELECT * FROM payments WHERE order_id = $1',
    [orderId],
  );
  return result.rows[0] || null;
}

module.exports = { createPayment, updatePaymentStatus, incrementAttemptCount, getPaymentByOrderId };
