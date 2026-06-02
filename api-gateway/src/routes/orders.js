/**
 * api-gateway/src/routes/orders.js
 *
 * Authenticated proxy routes for the Order Service.
 * Every route in this file requires a valid JWT — authMiddleware is applied
 * individually so it is clear at a glance which routes are protected.
 * Requests are forwarded to the Order Service (default http://localhost:3001)
 * after stripping the /api prefix from the path so the downstream service
 * receives clean paths (e.g. /api/orders → /orders).
 */
'use strict';

const { Router }              = require('express');
const { createProxyMiddleware } = require('http-proxy-middleware');
const authMiddleware          = require('../middleware/auth');
const config                  = require('../config');

const router = Router();

/**
 * Proxy instance that forwards all matched requests to the Order Service.
 * `pathRewrite` strips the leading /api segment so that:
 *   /api/orders        → /orders
 *   /api/orders/:id    → /orders/:id
 * `changeOrigin` rewrites the Host header to match the target.
 * @type {import('http-proxy-middleware').RequestHandler}
 */
const orderProxy = createProxyMiddleware({
  target:      config.services.order,
  changeOrigin: true,
  pathRewrite: { '^/api': '' },
});

/**
 * POST /api/orders — create a new order (auth required).
 * Proxied to POST /orders on the Order Service.
 * The authenticated user's identity is forwarded via the original JWT header.
 */
router.post('/api/orders', authMiddleware, orderProxy);

/**
 * GET /api/orders/:id — retrieve a single order by its UUID (auth required).
 * Proxied to GET /orders/:id on the Order Service.
 */
router.get('/api/orders/:id', authMiddleware, orderProxy);

/**
 * GET /api/orders — list orders (auth required).
 * Proxied to GET /orders on the Order Service.
 * Supports query parameters (e.g. ?status=RECEIVED&userId=…) passed through unchanged.
 */
router.get('/api/orders', authMiddleware, orderProxy);

module.exports = router;
