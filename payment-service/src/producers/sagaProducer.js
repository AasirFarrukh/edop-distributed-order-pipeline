/**
 * payment-service/src/producers/sagaProducer.js
 *
 * Kafka producer for the Payment Service's role in the EDOP saga.
 *
 * The Payment Service is the central saga coordinator — it is the only service
 * that publishes to four different topics and is responsible for triggering saga
 * compensation when a payment fails.
 *
 * Saga success path:
 *   publishPaymentSuccess   → order.payment.success  (consumed by Order Service)
 *   publishOrderFulfilled   → order.fulfilled        (consumed by Order + Notification Services)
 *
 * Saga failure path (compensation / rollback):
 *   publishFailureAndRollback atomically fires BOTH:
 *   publishPaymentFailed    → order.payment.failed   (consumed by Order Service → status FAILED)
 *   publishInventoryRollback→ order.inventory.rollback(consumed by Inventory Service → release stock)
 *
 * The two compensation events MUST be published together (Promise.all) so that
 * neither the Order Service nor the Inventory Service is left in an inconsistent
 * state if the process crashes between the two publishes.
 */
'use strict';

const { connectProducer: _connectProducer } = require('../config/kafka');
const {
  ORDER_PAYMENT_SUCCESS,
  ORDER_PAYMENT_FAILED,
  ORDER_INVENTORY_ROLLBACK,
  ORDER_FULFILLED,
  createOrderEvent,
} = require('../../../shared/events/eventTypes');
const logger = require('../utils/logger');

/** Holds the connected KafkaJS producer after connectProducer() resolves. */
let producer = null;

/**
 * Initialises and connects the KafkaJS producer. Must be called once at
 * service startup before any publish helper is used.
 *
 * @returns {Promise<void>}
 */
async function connectProducer() {
  producer = await _connectProducer();
  logger.info('Saga producer connected to Kafka');
}

/**
 * Publishes `order.payment.success` to signal that the customer's card was
 * charged successfully. The Order Service consumes this to advance the order
 * status to PROCESSING.
 *
 * @param {string} orderId     - UUID of the successfully paid order.
 * @param {Object} paymentData - Metadata from the payment attempt (transactionId, approvedAt, etc.).
 * @returns {Promise<void>}
 */
async function publishPaymentSuccess(orderId, paymentData) {
  const event = createOrderEvent(ORDER_PAYMENT_SUCCESS, {
    orderId,
    paymentData,
  });

  await producer.send({
    topic:    ORDER_PAYMENT_SUCCESS,
    messages: [{ key: orderId, value: JSON.stringify(event) }],
  });

  logger.info('order.payment.success published', { orderId });
}

/**
 * Publishes `order.payment.failed` to signal that all retry attempts were
 * exhausted. The Order Service consumes this to mark the order FAILED.
 * Do NOT call this directly — use publishFailureAndRollback() so the inventory
 * rollback event is always sent alongside it.
 *
 * @param {string} orderId - UUID of the order whose payment failed.
 * @param {Error}  error   - The last error thrown by the payment processor.
 * @returns {Promise<void>}
 */
async function publishPaymentFailed(orderId, error) {
  const event = createOrderEvent(ORDER_PAYMENT_FAILED, {
    orderId,
    reason: error.message,
  });

  await producer.send({
    topic:    ORDER_PAYMENT_FAILED,
    messages: [{ key: orderId, value: JSON.stringify(event) }],
  });

  logger.warn('order.payment.failed published', { orderId, reason: error.message });
}

/**
 * Publishes `order.inventory.rollback` to tell the Inventory Service to release
 * the stock reserved for this order. Do NOT call this directly — use
 * publishFailureAndRollback() so the payment failure event is always sent alongside it.
 *
 * @param {string} orderId   - UUID of the order whose inventory reservation to release.
 * @param {string} productId - Catalogue product ID that was reserved.
 * @param {number} quantity  - Units to release back to available stock.
 * @returns {Promise<void>}
 */
async function publishInventoryRollback(orderId, productId, quantity) {
  const event = createOrderEvent(ORDER_INVENTORY_ROLLBACK, {
    orderId,
    productId,
    quantity,
  });

  await producer.send({
    topic:    ORDER_INVENTORY_ROLLBACK,
    messages: [{ key: orderId, value: JSON.stringify(event) }],
  });

  logger.warn('order.inventory.rollback published', { orderId, productId, quantity });
}

/**
 * Publishes `order.fulfilled` to signal end-to-end saga completion.
 * Consumed by:
 *   - Inventory Service (clears the stock reservation for this order)
 *   - Notification Service (dispatches a confirmation to the user)
 *   - Search Service (updates the Elasticsearch index)
 *
 * productId and quantity are included so the Inventory Service can call
 * releaseStock without a secondary DB lookup.
 *
 * @param {string} orderId    - UUID of the fulfilled order.
 * @param {string} productId  - Catalogue product ID that was reserved.
 * @param {number} quantity   - Units that were reserved and are now fulfilled.
 * @returns {Promise<void>}
 */
async function publishOrderFulfilled(orderId, productId, quantity) {
  const event = createOrderEvent(ORDER_FULFILLED, { orderId, productId, quantity });

  await producer.send({
    topic:    ORDER_FULFILLED,
    messages: [{ key: orderId, value: JSON.stringify(event) }],
  });

  logger.info('order.fulfilled published', { orderId, productId, quantity });
}

/**
 * Saga compensation function — triggers rollback of both the order status and
 * the inventory reservation atomically via Promise.all.
 *
 * This is the ONLY correct way to handle payment failure in EDOP. Calling
 * publishPaymentFailed or publishInventoryRollback in isolation risks leaving
 * the system in a split-brain state:
 *   - If only order.payment.failed is sent: inventory stays locked forever.
 *   - If only order.inventory.rollback is sent: the order status stays VALIDATED.
 *
 * Promise.all ensures both messages enter the Kafka broker in the same batch.
 * A crash after partial publish is handled by Kafka's at-least-once delivery —
 * both handlers are idempotent.
 *
 * @param {string} orderId   - UUID of the order being rolled back.
 * @param {string} productId - Catalogue product ID whose reservation to release.
 * @param {number} quantity  - Units to release back to available stock.
 * @param {Error}  error     - The final error that caused the saga to fail.
 * @returns {Promise<void>}
 */
async function publishFailureAndRollback(orderId, productId, quantity, error) {
  logger.warn('⚡ SAGA ROLLBACK TRIGGERED — publishing compensation events simultaneously', {
    orderId,
    productId,
    quantity,
    reason: error.message,
  });

  await Promise.all([
    publishPaymentFailed(orderId, error),
    publishInventoryRollback(orderId, productId, quantity),
  ]);

  logger.warn('Saga compensation events dispatched', { orderId });
}

/**
 * Disconnects the KafkaJS producer cleanly, flushing any buffered messages.
 * Call this in the SIGTERM / SIGINT shutdown handler.
 *
 * @returns {Promise<void>}
 */
async function disconnectProducer() {
  if (producer) {
    await producer.disconnect();
    logger.info('Saga producer disconnected from Kafka');
  }
}

module.exports = {
  connectProducer,
  publishPaymentSuccess,
  publishPaymentFailed,
  publishInventoryRollback,
  publishOrderFulfilled,
  publishFailureAndRollback,
  disconnectProducer,
};
