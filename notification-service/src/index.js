/**
 * notification-service/src/index.js
 *
 * Entry point for the Notification Service.
 * Connects to Kafka and starts the consumer group that listens for terminal
 * order events (order.fulfilled, order.cancelled) to dispatch user-facing
 * notifications (email, SMS, push, etc.). Also exposes /health and /metrics
 * endpoints so the service integrates with standard EDOP monitoring.
 */
'use strict';

const express = require('express');
const config = require('./config');

const app = express();

app.use(express.json());

/** Health check — used by load balancers and uptime monitors. */
app.get('/health', (_req, res) => {
  res.json({ status: 'ok', service: 'notification-service' });
});

app.listen(config.port, () => {
  console.log(`notification-service listening on port ${config.port}`);
});

module.exports = app;
