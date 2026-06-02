/**
 * api-gateway/src/routes/inventory.js
 *
 * Public proxy routes for the Inventory Service.
 * Inventory reads do not require authentication so the product catalogue can
 * be browsed by unauthenticated clients (e.g. the public-facing storefront).
 * Requests are forwarded to the Inventory Service (default http://localhost:3002)
 * after stripping the /api prefix from the path.
 */
'use strict';

const { Router }              = require('express');
const { createProxyMiddleware } = require('http-proxy-middleware');
const config                  = require('../config');

const router = Router();

/**
 * Proxy instance that forwards all matched requests to the Inventory Service.
 * `pathRewrite` strips the leading /api segment so that:
 *   /api/inventory              → /inventory
 *   /api/inventory/:productId   → /inventory/:productId
 * `changeOrigin` rewrites the Host header to match the target.
 * @type {import('http-proxy-middleware').RequestHandler}
 */
const inventoryProxy = createProxyMiddleware({
  target:      config.services.inventory,
  changeOrigin: true,
  pathRewrite: { '^/api': '' },
});

/**
 * GET /api/inventory — list all products with their current stock levels.
 * Proxied to GET /inventory on the Inventory Service.
 */
router.get('/api/inventory', inventoryProxy);

/**
 * GET /api/inventory/:productId — retrieve a single product's stock details.
 * Proxied to GET /inventory/:productId on the Inventory Service.
 */
router.get('/api/inventory/:productId', inventoryProxy);

module.exports = router;
