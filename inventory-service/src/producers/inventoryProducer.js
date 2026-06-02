/**
 * inventory-service/src/producers/inventoryProducer.js
 *
 * Kafka producer for the Inventory Service.
 * Manages a single shared KafkaJS producer instance and exposes typed helpers
 * for the two events this service can publish:
 *   - order.inventory.reserved — signals the Payment Service to proceed.
 *   - order.cancelled          — signals saga failure when reservation is impossible.
 *
 * Call connectProducer() once at service startup and disconnectProducer() in
 * the graceful-shutdown handler to flush buffered messages before process exit.
 */
'use strict';

const { connectProducer: _connectProducer }          = require('../config/kafka');
const { ORDER_INVENTORY_RESERVED, ORDER_CANCELLED, createOrderEvent }
                                                      = require('../../../shared/events/eventTypes');
const logger                                          = require('../utils/logger');

/** Holds the connected KafkaJS producer after connectProducer() resolves. */
let producer = null;

/**
 * Initialises and connects the KafkaJS producer. Must be called once at
 * service startup before either publish helper is used.
 *
 * @returns {Promise<void>}
 */
async function connectProducer() {
  producer = await _connectProducer();
  logger.info('Inventory producer connected to Kafka');
}

/**
 * Publishes an `order.inventory.reserved` event to tell the Payment Service
 * that stock has been successfully reserved and it may attempt to charge the
 * customer. The `amount` (total order price) is forwarded so the Payment
 * Service knows exactly how much to charge without querying back.
 *
 * @param {string} orderId    - UUID of the order whose stock was reserved.
 * @param {string} productId  - Catalogue product ID that was reserved.
 * @param {number} quantity   - Number of units reserved.
 * @param {number} amount     - Total order price (quantity × unit price).
 * @returns {Promise<void>}
 */
async function publishInventoryReserved(orderId, productId, quantity, amount) {
  const event = createOrderEvent(ORDER_INVENTORY_RESERVED, {
    orderId,
    productId,
    quantity,
    amount,
  });

  await producer.send({
    topic:    ORDER_INVENTORY_RESERVED,
    messages: [{ key: orderId, value: JSON.stringify(event) }],
  });

  logger.info('order.inventory.reserved published', { orderId, productId, quantity });
}

/**
 * Publishes an `order.cancelled` event to signal that the inventory reservation
 * failed (insufficient stock or an optimistic-lock conflict) and the saga must
 * be aborted. The `reason` string is logged and stored by downstream consumers
 * for customer-facing error messaging.
 *
 * @param {string} orderId - UUID of the order that could not be fulfilled.
 * @param {string} reason  - Human-readable failure reason (e.g. 'Insufficient stock').
 * @returns {Promise<void>}
 */
async function publishOrderCancelled(orderId, reason) {
  const event = createOrderEvent(ORDER_CANCELLED, {
    orderId,
    reason,
  });

  await producer.send({
    topic:    ORDER_CANCELLED,
    messages: [{ key: orderId, value: JSON.stringify(event) }],
  });

  logger.warn('order.cancelled published — inventory reservation failed', { orderId, reason });
}

/**
 * Disconnects the KafkaJS producer cleanly, flushing any buffered messages.
 * Call this inside the SIGTERM / SIGINT shutdown handler.
 *
 * @returns {Promise<void>}
 */
async function disconnectProducer() {
  if (producer) {
    await producer.disconnect();
    logger.info('Inventory producer disconnected from Kafka');
  }
}

module.exports = { connectProducer, publishInventoryReserved, publishOrderCancelled, disconnectProducer };
