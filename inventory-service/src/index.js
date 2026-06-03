/**
 * inventory-service/src/index.js
 *
 * Entry point for the Inventory Service.
 * Bootstraps dependencies in strict order — PostgreSQL verification, then Redis
 * connectivity check, then Kafka producer, then Kafka consumer — before the
 * HTTP server starts accepting traffic. If any dependency fails the process
 * exits with code 1 so the process manager can restart cleanly.
 *
 * Endpoints:
 *   GET /health    — liveness probe (no auth)
 *   GET /metrics   — Prometheus scrape endpoint (no auth)
 *   GET /inventory — product catalogue with stock levels (via routes/inventory.js)
 *
 * Graceful shutdown on SIGTERM / SIGINT:
 *   1. Stop accepting new HTTP connections (server.close).
 *   2. Disconnect Kafka producer (flush buffered messages).
 *   3. Disconnect Kafka consumer (commit offsets).
 *   4. Quit Redis connection.
 */
'use strict';

const express = require('express');
const cors    = require('cors');
const config  = require('./config');
const logger  = require('./utils/logger');
const { query }                                        = require('./db/connection');
const { redis }                                        = require('./cache/redisCache');
const { register }                                     = require('./metrics/prometheus');
const { connectProducer, disconnectProducer }          = require('./producers/inventoryProducer');
const { connectAndRun, disconnectConsumer }            = require('./consumers/orderConsumer');
const inventoryRoutes                                  = require('./routes/inventory');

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
  res.json({ status: 'ok', service: 'inventory-service' });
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
app.use('/inventory', inventoryRoutes);

// ── Bootstrap ─────────────────────────────────────────────────────────────────

/**
 * Connects to all external dependencies and starts the HTTP server.
 * Dependency startup order: DB → Redis → Kafka producer → Kafka consumer → HTTP.
 *
 * @returns {Promise<void>}
 */
async function start() {
  try {
    // Lightweight DB connectivity check
    await query('SELECT 1');
    logger.info('Database connection verified');

    // ioredis connects lazily — ping confirms the connection is actually up
    await redis.ping();
    logger.info('Redis connection verified');

    await connectProducer();
    await connectAndRun();

    const server = app.listen(config.port, () => {
      logger.info('inventory-service started', { port: config.port, env: config.nodeEnv });
    });

    // ── Graceful shutdown ───────────────────────────────────────────────────

    /**
     * Drains in-flight HTTP requests then disconnects all external connections
     * in reverse-startup order to avoid losing messages or corrupting state.
     *
     * @param {string} signal - OS signal that triggered shutdown.
     * @returns {void}
     */
    function shutdown(signal) {
      logger.info(`${signal} received — shutting down inventory-service`);
      server.close(async () => {
        await disconnectProducer();
        await disconnectConsumer();
        await redis.quit();
        logger.info('Shutdown complete. Exiting.');
        process.exit(0);
      });
    }

    process.on('SIGTERM', () => shutdown('SIGTERM'));
    process.on('SIGINT',  () => shutdown('SIGINT'));
  } catch (err) {
    logger.error('inventory-service failed to start', { error: err.message });
    process.exit(1);
  }
}

start();

module.exports = app;
