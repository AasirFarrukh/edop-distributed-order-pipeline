/**
 * api-gateway/src/routes/search.js
 *
 * Public proxy routes for the Search Service.
 * Order search is unauthenticated and read-only — no order data is exposed
 * beyond what the Search Service chooses to index. Requests are forwarded to
 * the Search Service (default http://localhost:3005) after stripping /api.
 */
'use strict';

const { Router }              = require('express');
const { createProxyMiddleware } = require('http-proxy-middleware');
const config                  = require('../config');

const router = Router();

/**
 * Proxy instance that forwards all matched requests to the Search Service.
 * `pathRewrite` strips the leading /api segment so that:
 *   /api/search   → /search
 * `changeOrigin` rewrites the Host header to match the target.
 * @type {import('http-proxy-middleware').RequestHandler}
 */
const searchProxy = createProxyMiddleware({
  target:      config.services.search,
  changeOrigin: true,
  pathRewrite: { '^/api': '' },
});

/**
 * GET /api/search — full-text order search.
 * Proxied to GET /search on the Search Service.
 * Accepts query parameters (e.g. ?q=laptop&status=FULFILLED) passed through unchanged.
 */
router.get('/api/search', searchProxy);

module.exports = router;
