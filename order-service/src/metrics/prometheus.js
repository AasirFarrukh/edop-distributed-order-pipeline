/**
 * order-service/src/metrics/prometheus.js
 *
 * Prometheus metrics for the Order Service.
 * Registers three custom application metrics alongside the default Node.js
 * runtime metrics (heap, CPU, event-loop lag). Metrics are exported so
 * controllers and saga consumers can increment them at the right points.
 *
 * Serve `await register.metrics()` on GET /metrics with `register.contentType`
 * so the Prometheus scraper can collect them without additional configuration.
 */
'use strict';

const client = require('prom-client');

client.collectDefaultMetrics({ prefix: 'order_service_' });

/**
 * Counts every order successfully persisted to the database.
 * Increment this in the createOrder controller after the INSERT succeeds.
 * Used to track order intake rate and detect sudden drops in traffic.
 * @type {import('prom-client').Counter<string>}
 */
const ordersCreatedTotal = new client.Counter({
  name: 'orders_created_total',
  help: 'Total number of orders created by the Order Service',
});

/**
 * Counts every order status transition, labelled by the new status value.
 * Increment this in updateOrderStatus calls throughout the service.
 * Used to monitor the distribution of terminal states and saga throughput.
 * @type {import('prom-client').Counter<string>}
 */
const ordersStatusChangeTotal = new client.Counter({
  name:       'orders_status_change_total',
  help:       'Total number of order status transitions, labelled by the new status',
  labelNames: ['status'],
});

/**
 * Records the end-to-end time (in seconds) from order creation to a terminal
 * saga state. Start the timer on order creation and observe it when the saga
 * consumer receives a terminal event (FULFILLED, CANCELLED, FAILED).
 * Used for p50/p95/p99 order processing latency dashboards.
 * @type {import('prom-client').Histogram<string>}
 */
const orderProcessingDurationSeconds = new client.Histogram({
  name:    'order_processing_duration_seconds',
  help:    'End-to-end order processing time in seconds from creation to terminal saga state',
  buckets: [0.1, 0.5, 1, 2, 5, 10, 30, 60, 120],
});

/**
 * The prom-client registry that holds all metrics registered in this process.
 * @type {import('prom-client').Registry}
 */
const register = client.register;

module.exports = {
  ordersCreatedTotal,
  ordersStatusChangeTotal,
  orderProcessingDurationSeconds,
  register,
};
