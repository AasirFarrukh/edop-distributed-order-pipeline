/**
 * shared/events/eventTypes.js
 *
 * Single source of truth for all Kafka topic name constants and event payload
 * construction across the EDOP microservices. Import the topic constants
 * instead of hardcoding strings to prevent typo-related routing bugs, and use
 * createOrderEvent() to produce consistent event envelopes so every Kafka
 * message carries the same metadata shape (eventId, eventType, timestamp, data).
 */
'use strict';

const { v4: uuidv4 } = require('uuid');

// ---------------------------------------------------------------------------
// Topic constants
// ---------------------------------------------------------------------------

/**
 * Published by the Order Service after a new order is persisted to the DB.
 * Consumed by: Inventory Service (to reserve stock).
 * @type {string}
 */
const ORDER_CREATED = 'order.created';

/**
 * Published by the Inventory Service once stock is successfully reserved.
 * Consumed by: Payment Service (to attempt charge).
 * @type {string}
 */
const ORDER_INVENTORY_RESERVED = 'order.inventory.reserved';

/**
 * Published by the Payment Service on a successful payment charge.
 * Consumed by: Order Service (status → FULFILLED), Notification Service.
 * @type {string}
 */
const ORDER_PAYMENT_SUCCESS = 'order.payment.success';

/**
 * Published by the Payment Service after all retry attempts are exhausted.
 * Consumed by: Order Service (status → CANCELLED), Inventory Service
 * (triggers rollback), Notification Service.
 * @type {string}
 */
const ORDER_PAYMENT_FAILED = 'order.payment.failed';

/**
 * Published by the Payment Service alongside ORDER_PAYMENT_FAILED to signal
 * that reserved stock must be released back to available inventory.
 * Consumed by: Inventory Service.
 * @type {string}
 */
const ORDER_INVENTORY_ROLLBACK = 'order.inventory.rollback';

/**
 * Published by the Order Service once the saga completes successfully.
 * Consumed by: Notification Service, Search Service (index update).
 * @type {string}
 */
const ORDER_FULFILLED = 'order.fulfilled';

/**
 * Published by the Order Service when an order is cancelled due to payment failure.
 * Consumed by: Notification Service, Search Service (index update).
 * @type {string}
 */
const ORDER_CANCELLED = 'order.cancelled';

// ---------------------------------------------------------------------------
// Event factory
// ---------------------------------------------------------------------------

/**
 * Builds a well-typed Kafka event envelope with a unique ID and ISO timestamp.
 * Every Kafka message published in EDOP must be constructed with this factory
 * so that all events share the same outer shape and can be traced by eventId.
 *
 * @param {string} eventType - One of the ORDER_* topic constants from this module.
 * @param {Object} data      - Domain-specific payload for this event (e.g. order details).
 * @returns {{ eventId: string, eventType: string, timestamp: string, data: Object }}
 *
 * @example
 * const event = createOrderEvent(ORDER_CREATED, { orderId, userId, productId });
 * await producer.send({ topic: ORDER_CREATED, messages: [{ value: JSON.stringify(event) }] });
 */
function createOrderEvent(eventType, data) {
  return {
    eventId: uuidv4(),
    eventType,
    timestamp: new Date().toISOString(),
    data,
  };
}

module.exports = {
  ORDER_CREATED,
  ORDER_INVENTORY_RESERVED,
  ORDER_PAYMENT_SUCCESS,
  ORDER_PAYMENT_FAILED,
  ORDER_INVENTORY_ROLLBACK,
  ORDER_FULFILLED,
  ORDER_CANCELLED,
  createOrderEvent,
};
