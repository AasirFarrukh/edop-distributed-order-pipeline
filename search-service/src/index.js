/**
 * search-service/src/index.js
 *
 * Entry point for the Search Service.
 * Connects to Elasticsearch and Kafka, starts the consumer that keeps the
 * orders index current by processing order lifecycle events, and exposes
 * HTTP endpoints for full-text order search queries. Also exposes /health
 * and /metrics for standard EDOP monitoring.
 */
'use strict';

const express = require('express');
const config = require('./config');

const app = express();

app.use(express.json());

/** Health check — used by load balancers and uptime monitors. */
app.get('/health', (_req, res) => {
  res.json({ status: 'ok', service: 'search-service' });
});

app.listen(config.port, () => {
  console.log(`search-service listening on port ${config.port}`);
});

module.exports = app;
