/**
 * api-gateway/src/index.js
 *
 * Single entry point for all external HTTP traffic entering the EDOP system.
 * This process is the only publicly exposed service — every client request
 * passes through here before reaching any microservice.
 *
 * Middleware stack (applied in order):
 *   1. CORS headers (allows requests from the Vite dev server)
 *   2. JSON body parsing
 *   3. Prometheus metrics tracking (measures all requests)
 *   4. Redis-backed rate limiting (rejects over-quota IPs early)
 *
 * Endpoints:
 *   GET  /health   — liveness probe (no auth, no rate-limit impact)
 *   GET  /metrics  — Prometheus scrape endpoint (no auth)
 *   POST /api/auth/token — issue a JWT (public)
 *   *    /api/orders/*   — proxied to Order Service (auth required)
 *   GET  /api/inventory/* — proxied to Inventory Service (public)
 *   GET  /api/search      — proxied to Search Service (public)
 *
 * Graceful shutdown on SIGTERM and SIGINT: stops accepting new connections
 * and waits for in-flight requests to drain before exiting.
 */
'use strict';

const express = require('express');
const cors    = require('cors');
const config  = require('./config');
const logger  = require('./utils/logger');
const { metricsMiddleware, register } = require('./metrics/prometheus');
const rateLimiter = require('./middleware/rateLimiter');

const authRoutes      = require('./routes/auth');
const orderRoutes     = require('./routes/orders');
const inventoryRoutes = require('./routes/inventory');
const searchRoutes    = require('./routes/search');

const app = express();

// ── Global middleware ─────────────────────────────────────────────────────────
app.use(cors({
  origin:         config.corsOrigin,
  methods:        ['GET', 'POST', 'PUT', 'DELETE', 'OPTIONS'],
  allowedHeaders: ['Content-Type', 'Authorization'],
  credentials:    true,
}));
app.use(express.json());
app.use(metricsMiddleware);  // instrument every request before any routing
app.use(rateLimiter);        // reject over-quota IPs before hitting business logic

// ── Management endpoints ──────────────────────────────────────────────────────

/**
 * GET /health — liveness probe for load balancers and container orchestrators.
 * Returns 200 immediately; does not require authentication or count against rate limit.
 *
 * @param {import('express').Request}  _req
 * @param {import('express').Response} res
 */
app.get('/health', (_req, res) => {
  res.json({ status: 'ok', service: 'api-gateway', timestamp: new Date() });
});

/**
 * GET /metrics — Prometheus scrape endpoint.
 * Returns all registered metrics (default Node.js + custom HTTP) in
 * Prometheus text exposition format. No authentication required so Prometheus
 * can scrape without needing a token.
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
app.use(authRoutes);       // POST /api/auth/token  — public
app.use(orderRoutes);      // POST|GET /api/orders  — JWT required (per-route)
app.use(inventoryRoutes);  // GET /api/inventory    — public
app.use(searchRoutes);     // GET /api/search       — public

// ── Start server ──────────────────────────────────────────────────────────────
const server = app.listen(config.port, () => {
  logger.info('api-gateway started', { port: config.port, env: config.nodeEnv });
});

// ── Graceful shutdown ─────────────────────────────────────────────────────────

/**
 * Closes the HTTP server gracefully: stops accepting new connections, waits
 * for all in-flight requests to complete, then exits with code 0.
 * Called on SIGTERM (Kubernetes / process manager) and SIGINT (Ctrl-C).
 *
 * @param {string} signal - The OS signal that initiated the shutdown sequence.
 * @returns {void}
 */
function shutdown(signal) {
  logger.info(`${signal} received — shutting down api-gateway gracefully`);
  server.close(() => {
    logger.info('All connections drained. Process exiting.');
    process.exit(0);
  });
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT',  () => shutdown('SIGINT'));

module.exports = app;
