/**
 * inventory-service/src/cache/redisCache.js
 *
 * Redis (Memurai) cache layer for the Inventory Service.
 * Stores the *available* stock level for each product under the key
 * `stock:{productId}` with a 1-hour TTL. This cache sits in front of the
 * PostgreSQL `products` table to reduce DB load during high-traffic reservation
 * bursts. All mutation helpers (decrement / increment) use atomic Redis commands
 * so concurrent requests cannot race each other inside the cache layer.
 *
 * Cache semantics:
 *   key:   stock:{productId}
 *   value: integer representing (stock_quantity - reserved_quantity) at last sync
 *   TTL:   3600 seconds — after expiry the next read falls back to the DB
 *
 * Important: the Redis value is a *hint*, not the authoritative count.
 * The PostgreSQL optimistic-lock in Inventory.reserveStock() is the true guard
 * against over-reservation. Redis is used to avoid unnecessary DB round-trips
 * when stock is clearly insufficient.
 */
'use strict';

const Redis  = require('ioredis');
const config = require('../config');
const logger = require('../utils/logger');

/** Cache key TTL in seconds. */
const STOCK_TTL_SECONDS = 3600;

/**
 * Shared ioredis client for the stock cache.
 * Exported so index.js can call redis.ping() at startup and redis.quit() on shutdown.
 * @type {import('ioredis').Redis}
 */
const redis = new Redis(config.redis.url);

redis.on('connect', () => logger.info('Inventory Redis cache connected'));
redis.on('error',   (err) => logger.error('Redis cache error', { error: err.message }));

/**
 * Returns the cached available stock for a product, or null on a cache miss.
 * Callers must treat a null return as a signal to read from the database and
 * then call syncFromDatabase() to warm the cache.
 *
 * @param {string} productId - The catalogue product ID (e.g. 'PROD-001').
 * @returns {Promise<number|null>} Available stock integer, or null if not cached.
 */
async function getStock(productId) {
  const value = await redis.get(`stock:${productId}`);
  return value === null ? null : parseInt(value, 10);
}

/**
 * Writes an available stock value to Redis with a STOCK_TTL_SECONDS TTL.
 * Used directly and also called internally by syncFromDatabase().
 *
 * @param {string} productId - The catalogue product ID.
 * @param {number} quantity  - Available stock to store.
 * @returns {Promise<void>}
 */
async function setStock(productId, quantity) {
  await redis.set(`stock:${productId}`, quantity, 'EX', STOCK_TTL_SECONDS);
}

/**
 * Atomically decrements the cached available stock by the given quantity.
 * Uses Redis DECRBY so concurrent reservation events cannot interleave partial
 * writes. Called immediately after a successful DB reservation to keep the
 * cache consistent.
 *
 * @param {string} productId - The catalogue product ID.
 * @param {number} quantity  - Units to subtract from the cached available count.
 * @returns {Promise<number>} The new cached value after decrement.
 */
async function decrementStock(productId, quantity) {
  return redis.decrby(`stock:${productId}`, quantity);
}

/**
 * Atomically increments the cached available stock by the given quantity.
 * Uses Redis INCRBY so concurrent rollback events cannot interleave.
 * Called immediately after a successful DB rollback to keep the cache consistent.
 *
 * @param {string} productId - The catalogue product ID.
 * @param {number} quantity  - Units to add back to the cached available count.
 * @returns {Promise<number>} The new cached value after increment.
 */
async function incrementStock(productId, quantity) {
  return redis.incrby(`stock:${productId}`, quantity);
}

/**
 * Warms the Redis cache for a product using the authoritative available stock
 * value read directly from PostgreSQL. Called on a cache miss so subsequent
 * requests in the same TTL window hit Redis instead of the DB.
 *
 * @param {string} productId - The catalogue product ID.
 * @param {number} quantity  - Available stock (stock_quantity - reserved_quantity) from DB.
 * @returns {Promise<void>}
 */
async function syncFromDatabase(productId, quantity) {
  await setStock(productId, quantity);
  logger.info('Redis stock cache warmed from database', { productId, quantity });
}

module.exports = { redis, getStock, setStock, decrementStock, incrementStock, syncFromDatabase };
