/**
 * order-service/src/index.js
 *
 * Entry point for the Order Service.
 * Bootstraps all dependencies in dependency order — PostgreSQL first, then the
 * Kafka producer, then the saga consumer — before the HTTP server begins
 * accepting requests. If any critical dependency fails to connect the process
 * exits immediately so the service never runs in a degraded state.
 *
 * Endpoints:
 *   GET  /health  — liveness probe (no auth)
 *   GET  /metrics — Prometheus scrape endpoint (no auth)
 *   *    /orders  — order CRUD routes (see src/routes/orders.js)
 *
 * Graceful shutdown on SIGTERM / SIGINT: drains in-flight HTTP requests, then
 * disconnects the Kafka producer and consumer before process.exit(0).
 */
'use strict';

const express = require('express');
const cors    = require('cors');
const config  = require('./config');
const logger  = require('./utils/logger');
const { query }                           = require('./db/connection');
const { register }                        = require('./metrics/prometheus');
const { connectProducer, disconnectProducer } = require('./producers/orderProducer');
const { connectAndRun, disconnectConsumer }   = require('./consumers/sagaConsumer');
const orderRoutes                         = require('./routes/orders');

const app = express();

app.use(cors({ origin: 'http://localhost:5173' }));
app.use(express.json());

// ── Management endpoints ──────────────────────────────────────────────────────

/**
 * GET /health — liveness probe for load balancers and uptime monitors.
 * Returns 200 as soon as the process is running; does not verify DB or Kafka.
 *
 * @param {import('express').Request}  _req
 * @param {import('express').Response} res
 */
app.get('/health', (_req, res) => {
  res.json({ status: 'ok', service: 'order-service' });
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

// ── Application routes ────────────────────────────────────────────────────────
app.use('/orders', orderRoutes);

// ── Bootstrap ─────────────────────────────────────────────────────────────────

/**
 * Connects to all external dependencies and starts the HTTP server.
 * Dependency startup order: DB → Kafka producer → Kafka consumer → HTTP server.
 * Exits with code 1 if any dependency fails so the process manager can restart.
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
      logger.info('order-service started', { port: config.port, env: config.nodeEnv });
    });

    // ── Graceful shutdown ───────────────────────────────────────────────────

    /**
     * Closes the HTTP server, then disconnects Kafka producer and consumer
     * in the correct order to avoid message loss.
     * Called on SIGTERM (process manager) and SIGINT (Ctrl-C).
     *
     * @param {string} signal - The OS signal that triggered the shutdown.
     * @returns {void}
     */
    function shutdown(signal) {
      logger.info(`${signal} received — shutting down order-service`);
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
    logger.error('order-service failed to start', { error: err.message });
    process.exit(1);
  }
}

start();

module.exports = app;
