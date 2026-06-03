/**
 * search-service/src/metrics/prometheus.js
 *
 * Prometheus metrics for the Search Service.
 * Collects default Node.js runtime metrics alongside three application metrics:
 * a counter for search requests (labelled by outcome), a counter for documents
 * indexed via Kafka events, and a histogram for search latency. Serve via
 * GET /metrics using the registry exported from this module.
 */
'use strict';

const client = require('prom-client');

client.collectDefaultMetrics({ prefix: 'search_service_' });

/**
 * Counts every search request handled by the service, broken out by outcome.
 * Label `status` is either 'success' (2xx response) or 'error' (5xx response).
 * @type {import('prom-client').Counter<string>}
 */
const searchRequestsTotal = new client.Counter({
  name:       'search_requests_total',
  help:       'Total number of search requests handled by the Search Service',
  labelNames: ['status'],
});

/**
 * Counts every order document successfully written to the Elasticsearch index.
 * A sustained gap between this counter and the Kafka consumer lag indicates
 * indexing failures that may cause stale search results.
 * @type {import('prom-client').Counter<string>}
 */
const documentsIndexedTotal = new client.Counter({
  name: 'documents_indexed_total',
  help: 'Total number of order documents successfully indexed in Elasticsearch',
});

/**
 * Measures Elasticsearch search query latency in seconds, from the moment the
 * HTTP request is received to the moment the response is sent. Use the
 * startTimer() / stopTimer() pattern for precise measurement.
 * @type {import('prom-client').Histogram<string>}
 */
const searchDurationSeconds = new client.Histogram({
  name:    'search_duration_seconds',
  help:    'Elasticsearch query latency in seconds',
  buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2],
});

/**
 * The prom-client registry holding all metrics for this process.
 * @type {import('prom-client').Registry}
 */
const register = client.register;

module.exports = {
  searchRequestsTotal,
  documentsIndexedTotal,
  searchDurationSeconds,
  register,
};
