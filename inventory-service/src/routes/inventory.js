/**
 * inventory-service/src/routes/inventory.js
 *
 * Express router for the Inventory Service.
 * Maps HTTP verb + path combinations to controller functions.
 * All paths are relative — this router is mounted at /inventory in index.js
 * so GET / resolves to GET /inventory and GET /:productId to GET /inventory/:productId.
 * Both endpoints are read-only and require no authentication.
 */
'use strict';

const { Router }            = require('express');
const inventoryController   = require('../controllers/inventoryController');

const router = Router();

/**
 * GET / → list all products with current stock and reservation levels.
 */
router.get('/', inventoryController.listInventory);

/**
 * GET /:productId → get a single product by its catalogue ID.
 * Returns 404 if the productId does not exist.
 */
router.get('/:productId', inventoryController.getProduct);

module.exports = router;
