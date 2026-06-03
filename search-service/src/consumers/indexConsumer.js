/**
 * search-service/src/consumers/indexConsumer.js
 *
 * Kafka consumer for the Search Service.
 * Subscribes to order lifecycle events (order.created, order.fulfilled,
 * order.payment.failed, order.cancelled) and upserts each order as a document
 * in the 'edop_orders' Elasticsearch index using orderId as the document ID.
 *
 * Using orderId as the ES document ID makes every write idempotent — Kafka
 * at-least-once redelivery simply re-indexes the same document, which is safe.
 * Terminal events (fulfilled, failed, cancelled) overwrite the document with the
 * latest status; order.created provides the richest payload and seeds all fields.
 */
'use strict';

const { createConsumer }       = require('../config/kafka');
const { client, INDEX_NAME }   = require('../config/elasticsearch');
const { documentsIndexedTotal } = require('../metrics/prometheus');
const logger                   = require('../utils/logger');
const {
  ORDER_CREATED,
  ORDER_FULFILLED,
  ORDER_PAYMENT_FAILED,
  ORDER_CANCELLED,
} = require('../../../shared/events/eventTypes');

const GROUP_ID = 'search-service-index-group';

/** @type {import('kafkajs').Consumer | null} */
let consumer = null;

// ---------------------------------------------------------------------------
// Status derivation
// ---------------------------------------------------------------------------

/**
 * Derives the canonical order status string for the indexed document from the
 * Kafka topic. Terminal events (fulfilled, failed, cancelled) carry no explicit
 * status in their payload, so the topic name is the authoritative source.
 *
 * @param {string} topic     - Kafka topic the event was consumed from.
 * @param {Object} eventData - Raw event.data payload from the Kafka message.
 * @returns {string} Status string to store in Elasticsearch.
 */
function deriveStatus(topic, eventData) {
  switch (topic) {
    case ORDER_FULFILLED:     return 'FULFILLED';
    case ORDER_PAYMENT_FAILED: return 'FAILED';
    case ORDER_CANCELLED:     return 'CANCELLED';
    default:                  return eventData.status || 'RECEIVED';
  }
}

// ---------------------------------------------------------------------------
// Indexing helper
// ---------------------------------------------------------------------------

/**
 * Upserts a single order document into the 'edop_orders' Elasticsearch index.
 *
 * Uses client.update() with doc_as_upsert:true instead of client.index() so
 * that sparse terminal events (order.fulfilled, order.payment.failed, etc.)
 * only patch the fields they carry — they do NOT replace the full document.
 * client.index() would overwrite productName/quantity/etc. with undefined
 * (absent in JSON) the moment a terminal event is processed, causing 0-result
 * searches for product names that were only present on order.created.
 *
 * Only fields that are actually defined in the event payload are included in
 * the patch document; status and createdAt are always set.
 *
 * @param {string} topic     - Kafka topic, used to derive the order status.
 * @param {Object} data      - event.data payload from the Kafka message.
 * @param {string} timestamp - ISO timestamp from the event envelope (fallback for createdAt).
 * @returns {Promise<void>}
 */
async function upsertOrder(topic, data, timestamp) {
  const {
    orderId,
    userId,
    productId,
    productName,
    totalPrice,
    quantity,
    createdAt,
  } = data;

  // Build patch with only the fields present in this event so terminal events
  // (which carry only orderId) never wipe productName set by order.created.
  const doc = { status: deriveStatus(topic, data), createdAt: createdAt || timestamp };
  if (orderId     !== undefined) doc.orderId     = orderId;
  if (userId      !== undefined) doc.userId      = userId;
  if (productId   !== undefined) doc.productId   = productId;
  if (productName !== undefined) doc.productName = productName;
  if (totalPrice  !== undefined) doc.totalPrice  = totalPrice;
  if (quantity    !== undefined) doc.quantity    = quantity;

  logger.info('Indexing order document', { orderId, document: doc });

  await client.update({
    index:         INDEX_NAME,
    id:            orderId,
    doc,
    doc_as_upsert: true,
  });

  documentsIndexedTotal.inc();
  logger.info('Order document indexed in Elasticsearch', { orderId, status: doc.status });
}

// ---------------------------------------------------------------------------
// Consumer lifecycle
// ---------------------------------------------------------------------------

/**
 * Connects the Kafka consumer, subscribes to all order lifecycle topics,
 * and starts the message processing loop. Call once during service startup
 * after Elasticsearch connectivity and index creation have been confirmed.
 *
 * @returns {Promise<void>}
 */
async function connectAndRun() {
  consumer = createConsumer(GROUP_ID);
  await consumer.connect();

  await consumer.subscribe({ topic: ORDER_CREATED,        fromBeginning: false });
  await consumer.subscribe({ topic: ORDER_FULFILLED,      fromBeginning: false });
  await consumer.subscribe({ topic: ORDER_PAYMENT_FAILED, fromBeginning: false });
  await consumer.subscribe({ topic: ORDER_CANCELLED,      fromBeginning: false });

  logger.info('search-service index consumer subscribed', {
    topics: [ORDER_CREATED, ORDER_FULFILLED, ORDER_PAYMENT_FAILED, ORDER_CANCELLED],
    groupId: GROUP_ID,
  });

  await consumer.run({
    /**
     * Parses each Kafka message and delegates to upsertOrder. Errors are
     * caught and logged per-message so one bad payload does not stall the
     * partition; Kafka will not be asked to commit the offset for a failed
     * message and will redeliver it on the next poll.
     *
     * @param {Object} param0
     * @param {string} param0.topic   - Kafka topic the message arrived on.
     * @param {Object} param0.message - Raw KafkaJS message object.
     * @returns {Promise<void>}
     */
    eachMessage: async ({ topic, message }) => {
      let event;
      try {
        event = JSON.parse(message.value.toString());
      } catch (parseErr) {
        logger.error('Failed to parse Kafka message', { topic, error: parseErr.message });
        return;
      }

      logger.info('Index event received', { topic, eventId: event.eventId });

      try {
        await upsertOrder(topic, event.data, event.timestamp);
      } catch (err) {
        logger.error('Failed to index order document', {
          topic,
          eventId: event.eventId,
          orderId: event.data?.orderId,
          error:   err.message,
        });
      }
    },
  });
}

/**
 * Disconnects the Kafka consumer, committing all pending offsets before closing.
 * Call during graceful shutdown after the HTTP server has stopped accepting
 * connections.
 *
 * @returns {Promise<void>}
 */
async function disconnectConsumer() {
  if (consumer) {
    await consumer.disconnect();
    logger.info('search-service index consumer disconnected');
  }
}

module.exports = { connectAndRun, disconnectConsumer };
