/**
 * notification-service/src/index.js
 *
 * Entry point for the Notification Service.
 * Starts the Kafka consumer for terminal order events (order.fulfilled,
 * order.payment.failed, order.cancelled) then opens the HTTP server.
 * Exposes /health and /metrics management endpoints for monitoring.
 *
 * Graceful shutdown on SIGTERM / SIGINT:
 *   1. Stop accepting new HTTP connections (server.close).
 *   2. Disconnect Kafka consumer (commit offsets cleanly).
 */
'use strict';

const express = require('express');
const cors    = require('cors');
const config  = require('./config');
const logger  = require('./utils/logger');
const { register }           = require('./metrics/prometheus');
const { connectAndRun, disconnectConsumer } = require('./consumers/eventConsumer');

const app = express();

app.use(cors({ origin: 'http://localhost:5173' }));
app.use(express.json());

// ── Management endpoints ──────────────────────────────────────────────────────

/**
 * GET /health — liveness probe for load balancers and uptime monitors.
 *
 * @param {import('express').Request}  _req
 * @param {import('express').Response} res
 */
app.get('/health', (_req, res) => {
  res.json({ status: 'ok', service: 'notification-service' });
});

/**
 * GET /metrics — Prometheus scrape endpoint.
 * Returns all registered metrics in Prometheus text exposition format.
 *
 * @param {import('express').Request}  _req
 * @param {import('express').Response} res
 * @returns {Promise<void>}
 */
app.get('/metrics', async (_req, res) => {
  try {
    res.set('Content-Type', register.contentType);
    res.end(await register.metrics());
  } catch (err) {
    logger.error('Failed to collect Prometheus metrics', { error: err.message });
    res.status(500).json({ error: err.message });
  }
});

// ── Bootstrap ─────────────────────────────────────────────────────────────────

/**
 * Connects to Kafka and starts the HTTP server.
 * Startup order: Kafka consumer → HTTP server.
 * Exits with code 1 on any startup failure so the process manager can restart.
 *
 * @returns {Promise<void>}
 */
async function start() {
  try {
    await connectAndRun();

    const server = app.listen(config.port, () => {
      logger.info('notification-service started', { port: config.port, env: config.nodeEnv });
    });

    // ── Graceful shutdown ─────────────────────────────────────────────────────

    /**
     * Drains in-flight HTTP requests then disconnects the Kafka consumer so
     * pending offsets are committed before the process exits.
     *
     * @param {string} signal - OS signal that triggered shutdown.
     * @returns {void}
     */
    function shutdown(signal) {
      logger.info(`${signal} received — shutting down notification-service`);
      server.close(async () => {
        await disconnectConsumer();
        logger.info('Shutdown complete. Exiting.');
        process.exit(0);
      });
    }

    process.on('SIGTERM', () => shutdown('SIGTERM'));
    process.on('SIGINT',  () => shutdown('SIGINT'));
  } catch (err) {
    logger.error('notification-service failed to start', { error: err.message });
    process.exit(1);
  }
}

start();

module.exports = app;
