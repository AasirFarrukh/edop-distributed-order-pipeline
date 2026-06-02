/**
 * inventory-service/src/metrics/prometheus.js
 *
 * Prometheus metrics for the Inventory Service.
 * Three custom application metrics are registered alongside the default
 * Node.js runtime metrics. Export individual metric instances so consumers
 * and producers can instrument them at the point of action rather than
 * passing metrics objects through call chains.
 *
 * Serve `await register.metrics()` on GET /metrics with `register.contentType`.
 */
'use strict';

const client = require('prom-client');

client.collectDefaultMetrics({ prefix: 'inventory_service_' });

/**
 * Tracks the current available stock level per product.
 * Set this gauge whenever stock is successfully synced from the DB or after
 * a reservation/rollback completes, so Grafana dashboards show live levels.
 * Label: productId — the catalogue product identifier (e.g. 'PROD-001').
 * @type {import('prom-client').Gauge<string>}
 */
const inventoryStockLevel = new client.Gauge({
  name:       'inventory_stock_level',
  help:       'Current available stock level (stock_quantity - reserved_quantity) per product',
  labelNames: ['productId'],
});

/**
 * Counts every reservation attempt, labelled by its outcome.
 * Increment with { result: 'success' } on a successful reservation or
 * { result: 'failed' } when the attempt throws (insufficient stock or lock
 * conflict). Used to build reservation failure-rate dashboards.
 * @type {import('prom-client').Counter<string>}
 */
const inventoryReservationTotal = new client.Counter({
  name:       'inventory_reservation_total',
  help:       'Total inventory reservation attempts labelled by result (success or failed)',
  labelNames: ['result'],
});

/**
 * Counts every stock rollback processed by the inventory consumer.
 * Increment once per successful order.inventory.rollback message handled.
 * Used to track saga failure rates and correlate with payment failure metrics.
 * @type {import('prom-client').Counter<string>}
 */
const inventoryRollbackTotal = new client.Counter({
  name: 'inventory_rollback_total',
  help: 'Total number of inventory rollbacks processed by the Inventory Service',
});

/**
 * The prom-client registry holding all metrics for this process.
 * @type {import('prom-client').Registry}
 */
const register = client.register;

module.exports = { inventoryStockLevel, inventoryReservationTotal, inventoryRollbackTotal, register };
