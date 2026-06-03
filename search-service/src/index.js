/**
 * search-service/src/index.js
 *
 * Entry point for the Search Service.
 * Bootstraps dependencies in order — Elasticsearch ping + index creation, then
 * Kafka consumer — before opening the HTTP server. If any dependency fails the
 * process exits with code 1 so the process manager can restart cleanly.
 *
 * Endpoints:
 *   GET /health  — liveness probe (no auth)
 *   GET /metrics — Prometheus scrape endpoint (no auth)
 *   GET /search  — full-text fuzzy order search (no auth, via routes/search.js)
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
const { client, createIndexIfNotExists } = require('./config/elasticsearch');
const { register }                       = require('./metrics/prometheus');
const { connectAndRun, disconnectConsumer } = require('./consumers/indexConsumer');
const searchRoutes                       = require('./routes/search');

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
  res.json({ status: 'ok', service: 'search-service' });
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
app.use('/', searchRoutes);

// ── Bootstrap ─────────────────────────────────────────────────────────────────

/**
 * Connects to all external dependencies and starts the HTTP server.
 * Startup order: Elasticsearch ping → index creation → Kafka consumer → HTTP.
 *
 * @returns {Promise<void>}
 */
async function start() {
  try {
    // Verify Elasticsearch is reachable before attempting index creation.
    await client.ping();
    logger.info('Elasticsearch connection verified');

    await createIndexIfNotExists();

    await connectAndRun();

    const server = app.listen(config.port, () => {
      logger.info('search-service started', { port: config.port, env: config.nodeEnv });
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
      logger.info(`${signal} received — shutting down search-service`);
      server.close(async () => {
        await disconnectConsumer();
        logger.info('Shutdown complete. Exiting.');
        process.exit(0);
      });
    }

    process.on('SIGTERM', () => shutdown('SIGTERM'));
    process.on('SIGINT',  () => shutdown('SIGINT'));
  } catch (err) {
    logger.error('search-service failed to start', { error: err.message });
    process.exit(1);
  }
}

start();

module.exports = app;
