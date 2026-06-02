/**
 * api-gateway/src/metrics/prometheus.js
 *
 * Registers Prometheus metrics for the API Gateway using prom-client.
 * Collects built-in Node.js runtime metrics (heap, CPU, event-loop lag, GC)
 * under the `api_gateway_` prefix, plus two custom HTTP metrics:
 *   - http_requests_total   (Counter)   — request rate and error-rate dashboards
 *   - http_request_duration_seconds (Histogram) — latency percentile dashboards
 *
 * Mount `metricsMiddleware` before route handlers so every request is measured.
 * Serve `register.metrics()` on the GET /metrics endpoint with the content-type
 * from `register.contentType` so Prometheus can scrape it without configuration.
 */
'use strict';

const client = require('prom-client');

// Collect default Node.js metrics prefixed to avoid collisions in a federated setup.
client.collectDefaultMetrics({ prefix: 'api_gateway_' });

/**
 * Counts every HTTP request processed by the gateway.
 * Labels: method (GET/POST/…), route (path), status (200/401/429/…).
 * Used to build request-rate and error-rate graphs in Grafana.
 * @type {import('prom-client').Counter<string>}
 */
const httpRequestsTotal = new client.Counter({
  name:       'http_requests_total',
  help:       'Total number of HTTP requests handled by the API Gateway',
  labelNames: ['method', 'route', 'status'],
});

/**
 * Measures the end-to-end duration of every HTTP request in seconds.
 * Labels: method (GET/POST/…), route (path).
 * Used to build p50/p95/p99 latency dashboards in Grafana.
 * @type {import('prom-client').Histogram<string>}
 */
const httpRequestDurationSeconds = new client.Histogram({
  name:       'http_request_duration_seconds',
  help:       'HTTP request latency in seconds for the API Gateway',
  labelNames: ['method', 'route'],
  buckets:    [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5],
});

/**
 * Express middleware that starts a latency timer on each incoming request and
 * records both the duration and a request count when the response finishes.
 * Must be mounted before route handlers to capture the full request lifecycle.
 *
 * @param {import('express').Request}      req
 * @param {import('express').Response}     res
 * @param {import('express').NextFunction} next
 * @returns {void}
 */
function metricsMiddleware(req, res, next) {
  const stopTimer = httpRequestDurationSeconds.startTimer({
    method: req.method,
    route:  req.path,
  });

  res.on('finish', () => {
    stopTimer();
    httpRequestsTotal.inc({
      method: req.method,
      route:  req.path,
      status: res.statusCode,
    });
  });

  next();
}

/**
 * The prom-client registry that holds all registered metrics for this process.
 * Call `await register.metrics()` to get the Prometheus text payload and
 * `register.contentType` to get the correct `Content-Type` header value.
 * @type {import('prom-client').Registry}
 */
const register = client.register;

module.exports = { metricsMiddleware, register };
