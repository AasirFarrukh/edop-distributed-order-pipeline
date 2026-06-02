/**
 * notification-service/src/metrics/prometheus.js
 *
 * Prometheus metrics for the Notification Service.
 * Collects default Node.js runtime metrics plus two application counters:
 * one for successfully dispatched notifications (by channel and event type)
 * and one for dispatch failures. Serve via GET /metrics using the registry
 * exported from this module.
 */
'use strict';

const client = require('prom-client');

client.collectDefaultMetrics({ prefix: 'notification_service_' });

/**
 * Counts every notification successfully dispatched, broken out by the
 * channel used (email, sms, push) and the Kafka event type that triggered it.
 * @type {import('prom-client').Counter<string>}
 */
const notificationsSentTotal = new client.Counter({
  name: 'notifications_sent_total',
  help: 'Total number of notifications successfully dispatched by the Notification Service',
  labelNames: ['channel', 'event_type'],
});

/**
 * Counts every notification dispatch failure, broken out by channel.
 * An alert rule on this counter rising faster than notificationsSentTotal
 * indicates a broken channel integration.
 * @type {import('prom-client').Counter<string>}
 */
const notificationsFailedTotal = new client.Counter({
  name: 'notifications_failed_total',
  help: 'Total number of notification dispatch failures in the Notification Service',
  labelNames: ['channel', 'event_type'],
});

/**
 * The prom-client registry holding all metrics for this process.
 * @type {import('prom-client').Registry}
 */
const register = client.register;

module.exports = {
  notificationsSentTotal,
  notificationsFailedTotal,
  register,
};
