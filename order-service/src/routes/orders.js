/**
 * order-service/src/routes/orders.js
 *
 * Express router for the Order Service.
 * Maps each HTTP verb and path to the corresponding controller function.
 * All paths here are relative — this router is mounted at /orders in index.js,
 * so GET / resolves to GET /orders, GET /:id to GET /orders/:id, etc.
 */
'use strict';

const { Router }         = require('express');
const orderController    = require('../controllers/orderController');

const router = Router();

/**
 * POST / → create a new order and publish order.created to start the saga.
 * Body: { userId, productId, productName, quantity, unitPrice, [idempotencyKey] }
 */
router.post('/', orderController.createOrder);

/**
 * GET /:id → retrieve a single order by UUID.
 * Returns 404 if the order does not exist.
 */
router.get('/:id', orderController.getOrder);

/**
 * GET / → list all orders for the authenticated user.
 * userId is resolved from req.user.userId or the x-user-id header.
 */
router.get('/', orderController.listOrders);

module.exports = router;
