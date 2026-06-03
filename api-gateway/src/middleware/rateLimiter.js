/**
 * api-gateway/src/middleware/rateLimiter.js
 *
 * Redis-backed rate limiter for the API Gateway.
 * Each client IP is allowed at most 100 requests per 60-second window.
 * State is stored in Redis (Memurai) so the limit is shared across multiple
 * gateway instances running behind a load balancer.
 *
 * Algorithm — fixed window with atomic Redis operations:
 *   1. INCR  rate_limit:{ip}  — atomically increment the counter.
 *   2. EXPIRE rate_limit:{ip} 60 — set TTL on the first hit in each window.
 *      (ioredis MULTI/EXEC ensures both commands execute without interleaving.)
 *   3. If the counter exceeds MAX_REQUESTS return 429; otherwise call next().
 *
 * If Redis is unavailable the limiter fails open so the gateway stays up —
 * a Redis outage should not take down the API.
 */
'use strict';

const Redis  = require('ioredis');
const config = require('../config');
const logger = require('../utils/logger');

/** Maximum requests allowed per IP per window. */
const MAX_REQUESTS   = 100;

/** Window duration in seconds. */
const WINDOW_SECONDS = 60;

/**
 * Shared ioredis client for the rate limiter.
 * One connection per process — reused for every request.
 * enableOfflineQueue:false makes commands fail immediately when Redis is
 * unreachable so the fail-open catch in rateLimiter() triggers instantly
 * instead of queuing indefinitely.
 * @type {import('ioredis').Redis}
 */
const redis = new Redis(config.redis.url, { enableOfflineQueue: false });

/**
 * Tracks the last logged error code so repeated reconnection attempts only
 * produce one log line instead of flooding the output.
 * Reset to null when the connection is restored.
 * @type {string|null}
 */
let lastLoggedErrorCode = null;

redis.on('connect', () => {
  lastLoggedErrorCode = null;
  logger.info('Rate limiter connected to Redis');
});

redis.on('error', (err) => {
  // ioredis connection errors store the useful info in err.code (e.g.
  // ECONNREFUSED), not err.message, which is often an empty string.
  const code = err.code || err.message || String(err);
  if (code !== lastLoggedErrorCode) {
    logger.error('Redis rate limiter unavailable — failing open', { code, error: err.message });
    lastLoggedErrorCode = code;
  }
});

/**
 * Atomically increments the request counter for the given key and sets its
 * TTL on the first request of each window using a Redis MULTI/EXEC pipeline.
 * The EXPIRE command is a no-op on subsequent requests because the TTL is
 * already counting down.
 *
 * @param {string} key - Redis key for this IP's counter (pattern: rate_limit:{ip}).
 * @returns {Promise<number>} The updated request count after increment.
 */
async function incrementCounter(key) {
  const pipeline = redis.multi();
  pipeline.incr(key);
  pipeline.expire(key, WINDOW_SECONDS);
  const results = await pipeline.exec();
  // results[n] = [error, value]; incr result is at index 0
  return results[0][1];
}

/**
 * Express middleware that enforces per-IP rate limiting.
 * Sets `X-RateLimit-Limit` and `X-RateLimit-Remaining` headers on every
 * response so clients can implement back-off without waiting for a 429.
 * Returns 429 with a JSON error body when the limit is exceeded.
 * Fails open if Redis is unavailable to keep the gateway running.
 *
 * @param {import('express').Request}      req
 * @param {import('express').Response}     res
 * @param {import('express').NextFunction} next
 * @returns {Promise<void>}
 */
async function rateLimiter(req, res, next) {
  const ip  = req.ip || req.socket.remoteAddress || 'unknown';
  const key = `rate_limit:${ip}`;

  try {
    const count = await incrementCounter(key);

    res.set('X-RateLimit-Limit',     String(MAX_REQUESTS));
    res.set('X-RateLimit-Remaining', String(Math.max(0, MAX_REQUESTS - count)));

    if (count > MAX_REQUESTS) {
      logger.warn('Rate limit exceeded', { ip, count });
      return res.status(429).json({ error: 'Too many requests, slow down' });
    }

    next();
  } catch (err) {
    logger.error('Rate limiter failed, allowing request through', { error: err.message });
    next();
  }
}

module.exports = rateLimiter;
