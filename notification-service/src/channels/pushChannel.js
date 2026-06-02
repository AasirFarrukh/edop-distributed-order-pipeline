/**
 * notification-service/src/channels/pushChannel.js
 *
 * Push notification channel for the Notification Service.
 * Simulates sending mobile push notifications by logging a formatted message.
 * In production this would use Firebase Cloud Messaging to deliver real pushes.
 */
'use strict';

const logger = require('../utils/logger');

/**
 * Sends (or simulates) a push notification to the specified user.
 * Logs a structured record so the output is visible in the service console
 * and capturable by a log aggregator without any FCM dependency.
 *
 * In production this would use Firebase Cloud Messaging.
 *
 * @param {Object} options
 * @param {string} options.userId  - ID of the user to notify (maps to an FCM device token in prod).
 * @param {string} options.title   - Push notification title (short, shown in the notification tray).
 * @param {string} options.body    - Push notification body text.
 * @param {string} options.orderId - Order ID this notification relates to.
 * @returns {Promise<void>}
 */
async function sendPush({ userId, title, body, orderId }) {
  logger.info([
    '🔔 PUSH NOTIFICATION SENT',
    `User: ${userId}`,
    `Title: ${title}`,
    `Body: ${body}`,
    `Order ID: ${orderId}`,
  ].join('\n'), { channel: 'push', orderId, userId });
}

module.exports = { sendPush };
