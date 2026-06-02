/**
 * notification-service/src/channels/emailChannel.js
 *
 * Email notification channel for the Notification Service.
 * Simulates sending transactional emails by logging a formatted message.
 * In production this would use nodemailer or SendGrid to deliver real messages.
 */
'use strict';

const logger = require('../utils/logger');

/**
 * Sends (or simulates) a transactional email to the specified recipient.
 * Logs a structured record so the output is visible in the service console
 * and capturable by a log aggregator without any external SMTP dependency.
 *
 * In production this would use nodemailer or SendGrid.
 *
 * @param {Object} options
 * @param {string} options.to       - Recipient email address.
 * @param {string} options.subject  - Email subject line.
 * @param {string} options.body     - Plain-text email body.
 * @param {string} options.orderId  - Order ID this notification relates to.
 * @param {string} options.status   - Order status that triggered the email.
 * @returns {Promise<void>}
 */
async function sendEmail({ to, subject, body, orderId, status }) {
  logger.info([
    '📧 EMAIL SENT',
    `To: ${to}`,
    `Subject: ${subject}`,
    `Body: ${body}`,
    `Order ID: ${orderId}`,
  ].join('\n'), { channel: 'email', orderId, status });
}

module.exports = { sendEmail };
