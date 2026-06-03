/**
 * payment-service/src/index.js
 *
 * Entry point for the Payment Service.
 * Bootstraps dependencies in strict order — PostgreSQL verification then Kafka
 * producer then Kafka consumer — before the HTTP server starts accepting traffic.
 * If any dependency fails the process exits with code 1.
 *
 * This service is the saga coordinator: it is the only service in EDOP that can
 * trigger saga compensation (rollback) by publishing both order.payment.failed
 * and order.inventory.rollback simultaneously.
 *
 * Endpoints:
 *   GET /health  — liveness probe (no auth)
 *   GET /metrics — Prometheus scrape endpoint (no auth)
 *
 * Graceful shutdown on SIGTERM / SIGINT:
 *   1. Stop accepting new HTTP connections.
 *   2. Disconnect Kafka producer (flush buffered messages).
 *   3. Disconnect Kafka consumer (commit offsets).
 */
'use strict';

const express = require('express');
const cors    = require('cors');
const config  = require('./config');
const logger  = require('./utils/logger');
const { query }                                    = require('./db/connection');
const { register }                                 = require('./metrics/prometheus');
const { connectProducer, disconnectProducer }      = require('./producers/sagaProducer');
const { connectAndRun, disconnectConsumer }        = require('./consumers/inventoryConsumer');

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
  res.json({ status: 'ok', service: 'payment-service' });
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
 * Connects to all external dependencies and starts the HTTP server.
 * Startup order: DB → Kafka producer → Kafka consumer → HTTP.
 * Exits with code 1 if any dependency fails to connect.
 *
 * @returns {Promise<void>}
 */
async function start() {
  try {
    await query('SELECT 1');
    logger.info('Database connection verified');

    await connectProducer();
    await connectAndRun();

    const server = app.listen(config.port, () => {
      logger.info('payment-service started', { port: config.port, env: config.nodeEnv });
    });

    // ── Graceful shutdown ───────────────────────────────────────────────────

    /**
     * Drains in-flight HTTP requests then disconnects Kafka connections in
     * reverse-startup order to avoid losing in-flight compensation messages.
     *
     * @param {string} signal - OS signal that triggered shutdown.
     * @returns {void}
     */
    function shutdown(signal) {
      logger.info(`${signal} received — shutting down payment-service`);
      server.close(async () => {
        await disconnectProducer();
        await disconnectConsumer();
        logger.info('Shutdown complete. Exiting.');
        process.exit(0);
      });
    }

    process.on('SIGTERM', () => shutdown('SIGTERM'));
    process.on('SIGINT',  () => shutdown('SIGINT'));
  } catch (err) {
    logger.error('payment-service failed to start', { error: err.message });
    process.exit(1);
  }
}

start();

module.exports = app;
