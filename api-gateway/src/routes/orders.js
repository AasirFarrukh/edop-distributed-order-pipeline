/**
 * api-gateway/src/routes/orders.js
 *
 * Authenticated proxy routes for the Order Service.
 * Every route in this file requires a valid JWT — authMiddleware is applied
 * individually so it is clear at a glance which routes are protected.
 * Requests are forwarded to the Order Service (default http://localhost:3001)
 * after stripping the /api prefix from the path so the downstream service
 * receives clean paths (e.g. /api/orders → /orders).
 *
 * Body re-streaming: express.json() upstream consumes the raw request stream.
 * The proxyReq handler writes the parsed body back onto the outgoing request
 * so the Order Service receives a complete JSON payload.
 */
'use strict';

const { Router }                = require('express');
const { createProxyMiddleware } = require('http-proxy-middleware');
const authMiddleware            = require('../middleware/auth');
const config                    = require('../config');
const logger                    = require('../utils/logger');

const router = Router();

/**
 * Proxy instance that forwards all matched requests to the Order Service.
 *
 * `pathRewrite`        — strips /api so /api/orders → /orders downstream.
 * `proxyTimeout`       — abort the upstream connection after 30 s.
 * `timeout`            — socket inactivity timeout, also 30 s.
 * `selfHandleResponse` — false: let the proxy stream the response as-is.
 * `on.proxyReq`        — re-serialises the Express-parsed body back into the
 *                        outgoing request stream (body was already consumed by
 *                        express.json() before this middleware ran).
 * `on.error`           — returns 502 JSON instead of crashing or hanging.
 *
 * @type {import('http-proxy-middleware').RequestHandler}
 */
const orderProxy = createProxyMiddleware({
  target:              config.services.order,
  changeOrigin:        true,
  pathRewrite:         { '^/api': '' },
  proxyTimeout:        30000,
  timeout:             30000,
  selfHandleResponse:  false,
  on: {
    /**
     * Re-writes the parsed request body onto the outgoing proxy request.
     * express.json() consumes req body as a stream; without this the Order
     * Service receives an empty body and responds with a 400 / aborts.
     *
     * @param {import('http').ClientRequest}     proxyReq
     * @param {import('express').Request}        req
     */
    proxyReq: (proxyReq, req) => {
      // Forward the authenticated user identity so the Order Service can
      // resolve req.headers['x-user-id'] in listOrders without needing
      // its own JWT middleware.
      if (req.user?.userId) {
        proxyReq.setHeader('x-user-id', req.user.userId);
      }

      if (req.body && Object.keys(req.body).length > 0) {
        const bodyData = JSON.stringify(req.body);
        proxyReq.setHeader('Content-Type',   'application/json');
        proxyReq.setHeader('Content-Length', Buffer.byteLength(bodyData));
        proxyReq.write(bodyData);
      }
    },

    /**
     * Catches proxy-level errors (ECONNREFUSED, timeouts, etc.) and returns
     * a 502 JSON response instead of leaving the client hanging.
     *
     * @param {Error}                        err
     * @param {import('express').Request}    req
     * @param {import('express').Response}   res
     */
    error: (err, req, res) => {
      logger.error('Order Service proxy error', { error: err.message, path: req.path });
      res.status(502).json({ error: 'Service unavailable' });
    },
  },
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
