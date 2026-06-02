/**
 * notification-service/src/consumers/eventConsumer.js
 *
 * Kafka consumer for the Notification Service.
 * Subscribes to the three terminal order events (order.fulfilled,
 * order.payment.failed, order.cancelled) and dispatches multi-channel
 * notifications via the channel modules in src/channels/.
 *
 * Each handler is idempotent — if Kafka redelivers an event the notification
 * is simply re-logged, which is acceptable for a simulation layer.
 */
'use strict';

const { createConsumer }  = require('../config/kafka');
const { sendEmail }       = require('../channels/emailChannel');
const { sendSms }         = require('../channels/smsChannel');
const { sendPush }        = require('../channels/pushChannel');
const logger              = require('../utils/logger');
const {
  ORDER_FULFILLED,
  ORDER_PAYMENT_FAILED,
  ORDER_CANCELLED,
} = require('../../../shared/events/eventTypes');
const {
  notificationsSentTotal,
  notificationsFailedTotal,
} = require('../metrics/prometheus');

const GROUP_ID = 'notification-service-event-group';

/** @type {import('kafkajs').Consumer | null} */
let consumer = null;

// ---------------------------------------------------------------------------
// Event handlers
// ---------------------------------------------------------------------------

/**
 * Handles order.fulfilled — dispatches an email and a push notification to
 * the customer confirming their order has been fulfilled and is on its way.
 *
 * @param {Object} event        - Parsed event envelope from Kafka.
 * @param {Object} event.data   - Domain payload containing orderId and userId.
 * @returns {Promise<void>}
 */
async function handleOrderFulfilled(event) {
  const { orderId, userId } = event.data;

  await sendEmail({
    to: 'customer@example.com',
    subject: 'Order Fulfilled!',
    body: `Your order ${orderId} has been fulfilled and is on its way!`,
    orderId,
    status: 'FULFILLED',
  });
  notificationsSentTotal.inc({ channel: 'email', event_type: ORDER_FULFILLED });

  await sendPush({
    userId: userId || 'user',
    title: 'Order Fulfilled!',
    body: `Order ${orderId} is complete`,
    orderId,
  });
  notificationsSentTotal.inc({ channel: 'push', event_type: ORDER_FULFILLED });
}

/**
 * Handles order.payment.failed — dispatches an email and an SMS alerting the
 * customer that their payment could not be processed and asking them to retry.
 *
 * @param {Object} event        - Parsed event envelope from Kafka.
 * @param {Object} event.data   - Domain payload containing orderId.
 * @returns {Promise<void>}
 */
async function handlePaymentFailed(event) {
  const { orderId } = event.data;

  await sendEmail({
    to: 'customer@example.com',
    subject: 'Payment Failed',
    body: `Payment for order ${orderId} failed. Please try again.`,
    orderId,
    status: 'FAILED',
  });
  notificationsSentTotal.inc({ channel: 'email', event_type: ORDER_PAYMENT_FAILED });

  await sendSms({
    to: '+1234567890',
    message: `Payment failed for order ${orderId}. Please contact support.`,
    orderId,
  });
  notificationsSentTotal.inc({ channel: 'sms', event_type: ORDER_PAYMENT_FAILED });
}

/**
 * Handles order.cancelled — dispatches an email informing the customer that
 * their order was cancelled due to insufficient stock.
 *
 * @param {Object} event        - Parsed event envelope from Kafka.
 * @param {Object} event.data   - Domain payload containing orderId.
 * @returns {Promise<void>}
 */
async function handleOrderCancelled(event) {
  const { orderId } = event.data;

  await sendEmail({
    to: 'customer@example.com',
    subject: 'Order Cancelled',
    body: `Order ${orderId} was cancelled due to insufficient stock.`,
    orderId,
    status: 'CANCELLED',
  });
  notificationsSentTotal.inc({ channel: 'email', event_type: ORDER_CANCELLED });
}

// ---------------------------------------------------------------------------
// Consumer lifecycle
// ---------------------------------------------------------------------------

/**
 * Connects the Kafka consumer, subscribes to all terminal order event topics,
 * and starts the message processing loop. Call once during service startup.
 *
 * @returns {Promise<void>}
 */
async function connectAndRun() {
  consumer = createConsumer(GROUP_ID);
  await consumer.connect();

  await consumer.subscribe({ topic: ORDER_FULFILLED,     fromBeginning: false });
  await consumer.subscribe({ topic: ORDER_PAYMENT_FAILED, fromBeginning: false });
  await consumer.subscribe({ topic: ORDER_CANCELLED,     fromBeginning: false });

  logger.info('notification-service event consumer subscribed', {
    topics: [ORDER_FULFILLED, ORDER_PAYMENT_FAILED, ORDER_CANCELLED],
    groupId: GROUP_ID,
  });

  await consumer.run({
    /**
     * Routes each incoming Kafka message to the correct handler based on the
     * eventType field inside the message value. Unknown event types are logged
     * as warnings and skipped (fail-open) so a misconfigured producer does not
     * block consumption of subsequent messages.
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

      logger.info('Notification event received', { topic, eventId: event.eventId });

      try {
        switch (topic) {
          case ORDER_FULFILLED:
            await handleOrderFulfilled(event);
            break;
          case ORDER_PAYMENT_FAILED:
            await handlePaymentFailed(event);
            break;
          case ORDER_CANCELLED:
            await handleOrderCancelled(event);
            break;
          default:
            logger.warn('Received message on unexpected topic', { topic });
        }
      } catch (err) {
        logger.error('Notification dispatch failed', {
          topic,
          eventId: event.eventId,
          error: err.message,
        });
        notificationsFailedTotal.inc({ channel: 'unknown', event_type: topic });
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
    logger.info('notification-service event consumer disconnected');
  }
}

module.exports = { connectAndRun, disconnectConsumer };
