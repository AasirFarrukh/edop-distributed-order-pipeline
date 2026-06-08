/**
 * payment-service/src/consumers/inventoryConsumer.js
 *
 * Kafka consumer that drives the payment step of the EDOP saga.
 * Listens for `order.inventory.reserved` — the signal from the Inventory Service
 * that stock has been locked and the order is ready to be charged.
 *
 * Full saga flow handled here:
 *   1. Create a PENDING payment record in PostgreSQL.
 *   2. Wrap the charge attempt in exponentialBackoff (max 3 tries, jittered delays).
 *      Each inner attempt increments attempt_count before calling the processor.
 *
 *   SUCCESS path (any attempt returns without throwing):
 *     updatePaymentStatus(SUCCESS) → publishPaymentSuccess → publishOrderFulfilled
 *     The order saga completes; Notification and Search Services are informed.
 *
 *   FAILURE path (all attempts exhausted):
 *     updatePaymentStatus(FAILED, lastError) → publishFailureAndRollback
 *     publishFailureAndRollback atomically fires BOTH order.payment.failed AND
 *     order.inventory.rollback via Promise.all so neither downstream service is
 *     left in an inconsistent state.
 *
 * The handler is wrapped in a top-level try/catch so even a DB failure during
 * createPayment triggers the rollback path rather than leaving an orphaned
 * inventory reservation.
 */
'use strict';

const { createConsumer }                              = require('../config/kafka');
const { createPayment, updatePaymentStatus, incrementAttemptCount }
                                                      = require('../models/Payment');
const {
  publishPaymentSuccess,
  publishOrderFulfilled,
  publishFailureAndRollback,
}                                                     = require('../producers/sagaProducer');
const { exponentialBackoff }                          = require('../utils/retry');
const { ORDER_INVENTORY_RESERVED }                    = require('../../../shared/events/eventTypes');
const {
  paymentsAttemptedTotal,
  paymentsSuccessTotal,
  paymentsFailedTotal,
  sagaRollbackTriggeredTotal,
  paymentProcessingDurationSeconds,
}                                                     = require('../metrics/prometheus');
const logger                                          = require('../utils/logger');

/** Consumer group ID shared across all Payment Service replicas. */
const GROUP_ID = 'payment-service-inventory-group';

/** Holds the connected KafkaJS consumer after connectAndRun() resolves. */
let consumer = null;

/**
 * Processes a single `order.inventory.reserved` event.
 *
 * Creates a PENDING payment record, then attempts to charge the customer up to
 * three times via exponential backoff. On success, publishes the two fulfilment
 * events. On failure, invokes the saga compensation function which simultaneously
 * publishes the payment-failed and inventory-rollback events.
 *
 * Demo trigger: quantity < 3 → SUCCESS; quantity >= 3 → FAILURE + rollback.
 * Replace the quantity check in attemptPayment() with a real processor SDK call
 * in production.
 *
 * @param {Object} event      - Parsed createOrderEvent() envelope.
 * @param {Object} event.data
 * @param {string} event.data.orderId   - UUID of the order to charge.
 * @param {string} event.data.productId - Catalogue product reserved (needed for rollback).
 * @param {number} event.data.quantity  - Units reserved (needed for rollback).
 * @param {number} event.data.amount    - Total charge amount (= order totalPrice).
 * @returns {Promise<void>}
 */
async function handleInventoryReserved(event) {
  const { orderId, productId, quantity, amount } = event.data;

  paymentsAttemptedTotal.inc();
  const stopTimer = paymentProcessingDurationSeconds.startTimer();

  // ── Wrap the entire saga step so even a DB failure triggers compensation ───
  try {
    await createPayment({ orderId, amount });

    /**
     * A single charge attempt. Increments the DB counter before hitting the
     * processor so the count is accurate even if the process crashes mid-attempt.
     * Returns a payment-data object on success, throws on decline.
     *
     * Demo trigger (quantity-based, deterministic):
     *   quantity < 3  → payment SUCCEEDS → order reaches FULFILLED
     *   quantity >= 3 → payment FAILS   → Saga rollback fires
     * This makes demo outcomes predictable: order 1–2 units to fulfil, 3+ to fail.
     *
     * @returns {Promise<Object>} Simulated processor response.
     * @throws {Error} 'Payment declined by processor' on simulated decline.
     */
    async function attemptPayment() {
      await incrementAttemptCount(orderId);

      if (quantity < 3) {
        logger.info(`Payment approved — quantity ${quantity} is under the threshold`, { orderId, quantity });
        return {
          transactionId: `TXN-${Date.now()}`,
          approvedAt:    new Date().toISOString(),
        };
      }
      logger.warn(`Payment declined — quantity ${quantity} meets or exceeds the demo threshold of 3. Triggering Saga rollback.`, { orderId, quantity });
      throw new Error('Payment declined by processor');
    }

    // ── Retry loop with exponential backoff + jitter ──────────────────────
    const paymentData = await exponentialBackoff(attemptPayment, {
      maxAttempts: 3,
      baseDelayMs: 1000,
      maxDelayMs:  30000,
    });

    // ── SUCCESS PATH ──────────────────────────────────────────────────────
    await updatePaymentStatus(orderId, 'SUCCESS');
    await publishPaymentSuccess(orderId, { orderId, amount, ...paymentData });
    await publishOrderFulfilled(orderId, productId, quantity);

    paymentsSuccessTotal.inc();
    stopTimer();
    logger.info(`Payment succeeded for order ${orderId}`, { orderId, amount, ...paymentData });
  } catch (err) {
    // ── FAILURE PATH — Saga compensation ─────────────────────────────────
    // updatePaymentStatus may itself fail if createPayment never succeeded;
    // catch silently so the rollback publish always runs.
    await updatePaymentStatus(orderId, 'FAILED', err.message).catch((dbErr) => {
      logger.error('Failed to update payment status to FAILED', { orderId, error: dbErr.message });
    });

    await publishFailureAndRollback(orderId, productId, quantity, err);

    paymentsFailedTotal.inc();
    sagaRollbackTriggeredTotal.inc();
    stopTimer();
    logger.error(
      `Payment failed after all retries — Saga rollback triggered for order ${orderId}`,
      { orderId, error: err.message },
    );
  }
}

/**
 * Connects the Kafka consumer, subscribes to `order.inventory.reserved`, and
 * starts the message run loop. Dispatches each message to handleInventoryReserved.
 * Call once at service startup.
 *
 * @returns {Promise<void>}
 */
async function connectAndRun() {
  consumer = createConsumer(GROUP_ID);
  await consumer.connect();

  await consumer.subscribe({ topic: ORDER_INVENTORY_RESERVED, fromBeginning: false });

  logger.info('Inventory consumer subscribed', {
    topic:   ORDER_INVENTORY_RESERVED,
    groupId: GROUP_ID,
  });

  await consumer.run({
    /**
     * Routes each incoming Kafka message to the payment saga handler.
     *
     * @param {Object}                         payload
     * @param {string}                         payload.topic
     * @param {import('kafkajs').KafkaMessage} payload.message
     * @returns {Promise<void>}
     */
    eachMessage: async ({ topic, message }) => {
      let event;
      try {
        event = JSON.parse(message.value.toString());
      } catch {
        logger.warn('Payment consumer dropped unparseable message', { topic });
        return;
      }

      await handleInventoryReserved(event);
    },
  });
}

/**
 * Disconnects the Kafka consumer cleanly, committing offsets before exit.
 * Call in the SIGTERM / SIGINT shutdown handler.
 *
 * @returns {Promise<void>}
 */
async function disconnectConsumer() {
  if (consumer) {
    await consumer.disconnect();
    logger.info('Inventory consumer disconnected from Kafka');
  }
}

module.exports = { connectAndRun, disconnectConsumer };
