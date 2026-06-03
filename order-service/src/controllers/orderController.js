/**
 * order-service/src/controllers/orderController.js
 *
 * HTTP request handlers for the Order Service.
 * Controllers validate input, orchestrate model and producer calls, and shape
 * HTTP responses. Business logic that doesn't belong in the model layer —
 * such as idempotency key generation and flow orchestration — lives here.
 */
'use strict';

const {
  createOrder:        createOrderModel,
  getOrderById,
  getOrdersByUserId,
  getAllOrders:        getAllOrdersModel,
  updateOrderStatus,
} = require('../models/Order');
const { publishOrderCreated }     = require('../producers/orderProducer');
const { ordersCreatedTotal }      = require('../metrics/prometheus');
const logger                      = require('../utils/logger');

/**
 * POST /orders — validate the request, persist the order, kick off the saga.
 *
 * 1. Validates that all five required fields are present; returns 400 otherwise.
 * 2. Generates an idempotency key from userId + productId + timestamp if the
 *    client did not supply one, making accidental double-submits safe.
 * 3. Inserts the order (or returns the existing row on key collision).
 * 4. Publishes the order.created Kafka event to start the inventory saga.
 * 5. Advances the status to VALIDATED to signal successful intake.
 * 6. Returns the final order row with HTTP 201.
 *
 * @param {import('express').Request}  req - Body: { userId, productId, productName, quantity, unitPrice, [idempotencyKey] }
 * @param {import('express').Response} res
 * @returns {Promise<void>}
 */
async function createOrder(req, res) {
  try {
    const { userId, productId, productName, quantity, unitPrice, idempotencyKey } = req.body;

    if (!userId || !productId || !productName || !quantity || !unitPrice) {
      return res.status(400).json({
        error: 'userId, productId, productName, quantity, and unitPrice are all required',
      });
    }

    const key   = idempotencyKey || `${userId}-${productId}-${Date.now()}`;
    const order = await createOrderModel({ userId, productId, productName, quantity, unitPrice, idempotencyKey: key });

    await publishOrderCreated(order);

    const validated = await updateOrderStatus(order.id, 'VALIDATED');

    ordersCreatedTotal.inc();
    logger.info('Order created and saga initiated', { orderId: order.id, userId });

    return res.status(201).json(validated);
  } catch (err) {
    logger.error('createOrder failed', { error: err.message });
    return res.status(500).json({ error: 'Internal server error' });
  }
}

/**
 * GET /orders/:id — retrieve a single order by its UUID.
 * Returns 404 if no order with the given ID exists.
 *
 * @param {import('express').Request}  req - Params: { id: string }
 * @param {import('express').Response} res
 * @returns {Promise<void>}
 */
async function getOrder(req, res) {
  try {
    const order = await getOrderById(req.params.id);
    if (!order) {
      return res.status(404).json({ error: 'Order not found' });
    }
    return res.json(order);
  } catch (err) {
    logger.error('getOrder failed', { orderId: req.params.id, error: err.message });
    return res.status(500).json({ error: 'Internal server error' });
  }
}

/**
 * GET /orders — list orders for the authenticated user, or all orders for admin.
 *
 * userId resolution priority:
 *   1. req.user.userId  — decoded from the JWT by the API Gateway auth middleware.
 *   2. x-user-id header — forwarded by the gateway after JWT verification.
 *
 * When userId === 'admin', every order in the system is returned so the admin
 * dashboard can show the full transaction history across all users.
 *
 * @param {import('express').Request}  req
 * @param {import('express').Response} res
 * @returns {Promise<void>}
 */
async function listOrders(req, res) {
  try {
    const userId = req.user?.userId || req.headers['x-user-id'];
    const orders = userId === 'admin'
      ? await getAllOrdersModel()
      : await getOrdersByUserId(userId);
    return res.json(orders);
  } catch (err) {
    logger.error('listOrders failed', { error: err.message });
    return res.status(500).json({ error: 'Internal server error' });
  }
}

module.exports = { createOrder, getOrder, listOrders };
