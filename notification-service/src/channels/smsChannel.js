/**
 * notification-service/src/channels/smsChannel.js
 *
 * SMS notification channel for the Notification Service.
 * Simulates sending SMS messages by logging a formatted message.
 * In production this would use Twilio to deliver real messages.
 */
'use strict';

const logger = require('../utils/logger');

/**
 * Sends (or simulates) an SMS message to the specified phone number.
 * Logs a structured record so the output is visible in the service console
 * and capturable by a log aggregator without any Twilio dependency.
 *
 * In production this would use Twilio.
 *
 * @param {Object} options
 * @param {string} options.to       - Recipient phone number in E.164 format.
 * @param {string} options.message  - SMS message body (keep under 160 chars for single segment).
 * @param {string} options.orderId  - Order ID this notification relates to.
 * @returns {Promise<void>}
 */
async function sendSms({ to, message, orderId }) {
  logger.info([
    '📱 SMS SENT',
    `To: ${to}`,
    `Message: ${message}`,
    `Order ID: ${orderId}`,
  ].join('\n'), { channel: 'sms', orderId });
}

module.exports = { sendSms };
