/**
 * order-service/src/consumers/sagaConsumer.js
 *
 * Kafka consumer for the Order Service's role in the EDOP saga.
 * Subscribes to transitional and terminal saga events from other services and
 * maps each event to an order status update in PostgreSQL. This keeps the
 * orders table as the single source of truth for the current saga state.
 *
 * Topic → status mapping:
 *   order.payment.success  →  PROCESSING   (payment charged, awaiting fulfilment)
 *   order.fulfilled        →  FULFILLED    (terminal: saga succeeded)
 *   order.payment.failed   →  FAILED       (terminal: payment exhausted all retries)
 *   order.cancelled        →  CANCELLED    (terminal: order cancelled)
 *
 * Each handler is idempotent — re-processing a duplicate message produces the
 * same DB state, so Kafka at-least-once delivery is safe here.
 */
'use strict';

const { createConsumer } = require('../config/kafka');
const { updateOrderStatus } = require('../models/Order');
const {
  ORDER_PAYMENT_SUCCESS,
  ORDER_FULFILLED,
  ORDER_PAYMENT_FAILED,
  ORDER_CANCELLED,
} = require('../../../shared/events/eventTypes');
const {
  ordersStatusChangeTotal,
  orderProcessingDurationSeconds,
} = require('../metrics/prometheus');
const logger = require('../utils/logger');

/** Saga states that mark the end of the order lifecycle. */
const TERMINAL_STATUSES = new Set(['FULFILLED', 'FAILED', 'CANCELLED']);

/** Consumer group ID — all Order Service replicas share this group. */
const GROUP_ID = 'order-service-saga-group';

/** Holds the connected KafkaJS consumer after connectAndRun() resolves. */
let consumer = null;

/**
 * Lookup table mapping each Kafka topic to the order status it represents.
 * Avoids a brittle if/else chain and makes adding new saga steps a one-liner.
 * @type {Map<string, string>}
 */
const TOPIC_TO_STATUS = new Map([
  [ORDER_PAYMENT_SUCCESS, 'PROCESSING'],
  [ORDER_FULFILLED,       'FULFILLED'],
  [ORDER_PAYMENT_FAILED,  'FAILED'],
  [ORDER_CANCELLED,       'CANCELLED'],
]);

/**
 * Parses the raw Kafka message value and extracts the orderId from the event
 * envelope produced by createOrderEvent() in shared/events/eventTypes.js.
 *
 * @param {import('kafkajs').KafkaMessage} message - Raw KafkaJS message object.
 * @returns {string|null} The orderId string, or null if parsing fails.
 */
function extractOrderId(message) {
  try {
    const event = JSON.parse(message.value.toString());
    return event.data?.orderId || null;
  } catch {
    return null;
  }
}

/**
 * Connects the Kafka consumer, subscribes to all four saga topics, and starts
 * the run loop. Each message is dispatched to the status-update handler via
 * the TOPIC_TO_STATUS map. Call this once during service startup.
 *
 * @returns {Promise<void>}
 */
async function connectAndRun() {
  consumer = createConsumer(GROUP_ID);
  await consumer.connect();

  const topics = [...TOPIC_TO_STATUS.keys()];
  for (const topic of topics) {
    await consumer.subscribe({ topic, fromBeginning: false });
  }

  logger.info('Saga consumer subscribed to topics', { topics, groupId: GROUP_ID });

  await consumer.run({
    /**
     * Processes a single Kafka message by looking up the target status from
     * TOPIC_TO_STATUS and writing the update to PostgreSQL.
     * Also increments ordersStatusChangeTotal for every transition and, for
     * terminal statuses, observes orderProcessingDurationSeconds using the
     * gap between order creation and now.
     *
     * @param {Object}                         payload
     * @param {string}                         payload.topic   - Topic the message arrived on.
     * @param {import('kafkajs').KafkaMessage} payload.message - Raw KafkaJS message.
     * @returns {Promise<void>}
     */
    eachMessage: async ({ topic, message }) => {
      const newStatus = TOPIC_TO_STATUS.get(topic);
      const orderId   = extractOrderId(message);

      if (!orderId) {
        logger.warn('Saga consumer dropped unparseable message', { topic });
        return;
      }

      const updated = await updateOrderStatus(orderId, newStatus);

      // Track every status transition
      ordersStatusChangeTotal.inc({ status: newStatus });

      // For terminal events measure end-to-end saga duration
      if (updated && TERMINAL_STATUSES.has(newStatus)) {
        const durationSeconds = (Date.now() - new Date(updated.created_at).getTime()) / 1000;
        orderProcessingDurationSeconds.observe(durationSeconds);
      }

      logger.info('Order status updated via saga event', { orderId, newStatus, topic });
    },
  });
}

/**
 * Disconnects the Kafka consumer cleanly, committing the latest offsets so
 * messages are not reprocessed after a restart. Call this in the
 * SIGTERM / SIGINT shutdown handler.
 *
 * @returns {Promise<void>}
 */
async function disconnectConsumer() {
  if (consumer) {
    await consumer.disconnect();
    logger.info('Saga consumer disconnected from Kafka');
  }
}

module.exports = { connectAndRun, disconnectConsumer };
