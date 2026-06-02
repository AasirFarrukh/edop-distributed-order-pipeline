/**
 * payment-service/src/metrics/prometheus.js
 *
 * Prometheus metrics for the Payment Service.
 * Five application metrics are registered alongside the default Node.js runtime
 * metrics. The four counters let Grafana dashboards show payment funnel
 * conversion rates and saga failure rates in real time. The histogram captures
 * end-to-end payment processing latency including all retry delays.
 *
 * Serve `await register.metrics()` on GET /metrics with `register.contentType`.
 */
'use strict';

const client = require('prom-client');

client.collectDefaultMetrics({ prefix: 'payment_service_' });

/**
 * Counts every payment saga step initiated (one per order.inventory.reserved event).
 * Increment at the start of handleInventoryReserved before any async work.
 * @type {import('prom-client').Counter<string>}
 */
const paymentsAttemptedTotal = new client.Counter({
  name: 'payments_attempted_total',
  help: 'Total number of payment saga steps initiated by the Payment Service',
});

/**
 * Counts every payment that was successfully charged on any attempt.
 * Increment only after the processor confirms the charge (before publishing events).
 * @type {import('prom-client').Counter<string>}
 */
const paymentsSuccessTotal = new client.Counter({
  name: 'payments_success_total',
  help: 'Total number of payments successfully processed by the Payment Service',
});

/**
 * Counts every payment that exhausted all retry attempts without success.
 * Increment in the failure catch block, alongside sagaRollbackTriggeredTotal.
 * @type {import('prom-client').Counter<string>}
 */
const paymentsFailedTotal = new client.Counter({
  name: 'payments_failed_total',
  help: 'Total number of payments that failed after exhausting all retry attempts',
});

/**
 * Counts every saga compensation (rollback) sequence triggered by this service.
 * Should always equal paymentsFailedTotal; a divergence indicates a bug where
 * rollback was not triggered after a failure.
 * @type {import('prom-client').Counter<string>}
 */
const sagaRollbackTriggeredTotal = new client.Counter({
  name: 'saga_rollback_triggered_total',
  help: 'Total number of saga compensation (rollback) sequences triggered by the Payment Service',
});

/**
 * Measures end-to-end payment processing duration in seconds, from the moment
 * the order.inventory.reserved event is received to the moment success or
 * failure events are published. Includes all retry delays.
 * @type {import('prom-client').Histogram<string>}
 */
const paymentProcessingDurationSeconds = new client.Histogram({
  name:    'payment_processing_duration_seconds',
  help:    'End-to-end payment processing latency including retries, in seconds',
  buckets: [0.5, 1, 2, 3, 5, 10, 15, 30, 60],
});

/**
 * The prom-client registry holding all metrics for this process.
 * @type {import('prom-client').Registry}
 */
const register = client.register;

module.exports = {
  paymentsAttemptedTotal,
  paymentsSuccessTotal,
  paymentsFailedTotal,
  sagaRollbackTriggeredTotal,
  paymentProcessingDurationSeconds,
  register,
};
