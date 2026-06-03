/**
 * inventory-service/src/controllers/inventoryController.js
 *
 * HTTP request handlers for the Inventory Service.
 * These endpoints are read-only — all stock mutations happen asynchronously
 * through the Kafka consumer. Controllers call model functions and shape the
 * HTTP response; no business logic lives here.
 */
'use strict';

const { getAllProducts, getProductStock } = require('../models/Inventory');
const logger                             = require('../utils/logger');

/**
 * GET /inventory — returns all products with their current stock levels.
 * Available stock per product is (stock_quantity - reserved_quantity).
 * Used by the API Gateway to populate the product catalogue UI.
 *
 * @param {import('express').Request}  _req
 * @param {import('express').Response} res
 * @returns {Promise<void>}
 */
async function listInventory(_req, res) {
  try {
    const products = await getAllProducts();
    return res.json(products);
  } catch (err) {
    logger.error('listInventory failed', {
      error: err.message,
      stack: err.stack,
      name:  err.name,
      code:  err.code,   // PostgreSQL error code (e.g. 42P01) or Node network code (e.g. ECONNREFUSED)
    });
    return res.status(500).json({ error: 'Internal server error' });
  }
}

/**
 * GET /inventory/:productId — returns a single product's full stock row.
 * Returns 404 with a JSON error body if the productId does not exist in the
 * database so clients can distinguish "not found" from server errors.
 *
 * @param {import('express').Request}  req - Params: { productId: string }
 * @param {import('express').Response} res
 * @returns {Promise<void>}
 */
async function getProduct(req, res) {
  try {
    const product = await getProductStock(req.params.productId);
    if (!product) {
      return res.status(404).json({ error: 'Product not found' });
    }
    return res.json(product);
  } catch (err) {
    logger.error('getProduct failed', {
      productId: req.params.productId,
      error: err.message,
      stack: err.stack,
      name:  err.name,
      code:  err.code,
    });
    return res.status(500).json({ error: 'Internal server error' });
  }
}

module.exports = { listInventory, getProduct };
