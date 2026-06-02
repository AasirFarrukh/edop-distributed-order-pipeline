/**
 * inventory-service/src/consumers/orderConsumer.js
 *
 * Kafka consumer for the Inventory Service.
 * Subscribes to two topics that require stock mutations:
 *
 *   order.created
 *     Cache-aside read from Redis → DB fallback on cache miss → optimistic-locked
 *     DB reservation → Redis decrement → publish order.inventory.reserved.
 *     On any failure (insufficient stock, lock conflict, product not found)
 *     publishes order.cancelled so the saga aborts cleanly.
 *
 *   order.inventory.rollback
 *     Releases the DB reservation and increments the Redis cache to restore
 *     available stock. Published by the Payment Service after exhausting retries.
 *
 * Both handlers are idempotent: re-processing a duplicate message produces the
 * same final state because DB constraints and status columns prevent double-mutation.
 */
'use strict';

const { createConsumer } = require('../config/kafka');
const { getProductStock, reserveStock, releaseStock } = require('../models/Inventory');
const {
  getStock,
  decrementStock,
  incrementStock,
  syncFromDatabase,
}                           = require('../cache/redisCache');
const {
  publishInventoryReserved,
  publishOrderCancelled,
}                           = require('../producers/inventoryProducer');
const {
  ORDER_CREATED,
  ORDER_INVENTORY_ROLLBACK,
}                           = require('../../../shared/events/eventTypes');
const {
  inventoryReservationTotal,
  inventoryRollbackTotal,
  inventoryStockLevel,
}                           = require('../metrics/prometheus');
const logger                = require('../utils/logger');

/** Consumer group ID shared across all Inventory Service replicas. */
const GROUP_ID = 'inventory-service-order-group';

/** Holds the connected KafkaJS consumer after connectAndRun() resolves. */
let consumer = null;

/**
 * Handles an `order.created` event.
 *
 * Flow:
 *   1. Read available stock from Redis (O(1), no DB round-trip on cache hit).
 *   2. On cache miss: read DB, sync value to Redis with a 1-hour TTL.
 *   3. Attempt optimistic-locked DB reservation (SELECT FOR UPDATE + version check).
 *   4. Atomically decrement the Redis cache to keep it consistent.
 *   5. Publish order.inventory.reserved so the Payment Service can proceed.
 *   On any failure: publish order.cancelled and record the failure metric.
 *
 * @param {Object} event        - Parsed event envelope from createOrderEvent().
 * @param {Object} event.data
 * @param {string} event.data.orderId
 * @param {string} event.data.productId
 * @param {number} event.data.quantity
 * @param {number} event.data.totalPrice - Forwarded to Payment Service as `amount`.
 * @returns {Promise<void>}
 */
async function handleOrderCreated(event) {
  const { orderId, productId, quantity, totalPrice } = event.data;

  try {
    // --- Cache-aside read ---
    let availableStock = await getStock(productId);

    if (availableStock === null) {
      // Cache miss — read from DB and warm the cache
      const product = await getProductStock(productId);
      if (!product) {
        throw new Error(`Product not found: ${productId}`);
      }
      availableStock = product.stock_quantity - product.reserved_quantity;
      await syncFromDatabase(productId, availableStock);
    }

    // --- Optimistic-locked DB reservation ---
    const updated = await reserveStock(productId, orderId, quantity);

    // --- Keep Redis consistent with the committed DB state ---
    const newCached = await decrementStock(productId, quantity);
    inventoryStockLevel.set({ productId }, newCached);

    // --- Signal the Payment Service ---
    await publishInventoryReserved(orderId, productId, quantity, totalPrice);

    inventoryReservationTotal.inc({ result: 'success' });
    logger.info('Stock reserved successfully', { orderId, productId, quantity, remaining: updated.stock_quantity - updated.reserved_quantity });
  } catch (err) {
    inventoryReservationTotal.inc({ result: 'failed' });
    logger.error('Stock reservation failed — cancelling order', {
      orderId,
      productId,
      reason: err.message,
    });
    await publishOrderCancelled(orderId, err.message);
  }
}

/**
 * Handles an `order.inventory.rollback` event.
 *
 * Releases the DB reservation (decrements reserved_quantity, increments version,
 * marks inventory_reservations row as RELEASED) and atomically increments the
 * Redis cache so the available stock is immediately visible to new reservations.
 *
 * @param {Object} event        - Parsed event envelope from createOrderEvent().
 * @param {Object} event.data
 * @param {string} event.data.orderId
 * @param {string} event.data.productId
 * @param {number} event.data.quantity
 * @returns {Promise<void>}
 */
async function handleInventoryRollback(event) {
  const { orderId, productId, quantity } = event.data;

  try {
    await releaseStock(productId, orderId, quantity);
    const newCached = await incrementStock(productId, quantity);
    inventoryStockLevel.set({ productId }, newCached);

    inventoryRollbackTotal.inc();
    logger.info('Inventory rollback completed', { orderId, productId, quantity });
  } catch (err) {
    logger.error('Inventory rollback failed', { orderId, productId, error: err.message });
  }
}

/**
 * Connects the Kafka consumer, subscribes to order.created and
 * order.inventory.rollback, and starts the message run loop. Each message is
 * dispatched to the appropriate handler by topic name. Call once at startup.
 *
 * @returns {Promise<void>}
 */
async function connectAndRun() {
  consumer = createConsumer(GROUP_ID);
  await consumer.connect();

  await consumer.subscribe({ topic: ORDER_CREATED,           fromBeginning: false });
  await consumer.subscribe({ topic: ORDER_INVENTORY_ROLLBACK, fromBeginning: false });

  logger.info('Order consumer subscribed', {
    topics:  [ORDER_CREATED, ORDER_INVENTORY_ROLLBACK],
    groupId: GROUP_ID,
  });

  await consumer.run({
    /**
     * Routes each incoming Kafka message to the correct domain handler.
     *
     * @param {Object}                         payload
     * @param {string}                         payload.topic
     * @param {import('kafkajs').KafkaMessage} payload.message
     * @returns {Promise<void>}
     */
    eachMessage: async ({ topic, message }) => {
      let event;
      try {
        event = JSON.parse(message.value.toString());
      } catch {
        logger.warn('Inventory consumer dropped unparseable message', { topic });
        return;
      }

      if (topic === ORDER_CREATED) {
        await handleOrderCreated(event);
      } else if (topic === ORDER_INVENTORY_ROLLBACK) {
        await handleInventoryRollback(event);
      }
    },
  });
}

/**
 * Disconnects the Kafka consumer cleanly, committing offsets before exit.
 * Call this in the SIGTERM / SIGINT shutdown handler.
 *
 * @returns {Promise<void>}
 */
async function disconnectConsumer() {
  if (consumer) {
    await consumer.disconnect();
    logger.info('Order consumer disconnected from Kafka');
  }
}

module.exports = { connectAndRun, disconnectConsumer };
