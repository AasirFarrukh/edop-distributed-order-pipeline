/**
 * api-gateway/src/config/index.js
 *
 * Loads environment variables from .env via dotenv and exports a typed
 * configuration object for the API Gateway. Throws at startup if any
 * required secret is absent so the process fails fast instead of running
 * with an invalid or insecure configuration.
 *
 * Import this module throughout the service — never read process.env directly.
 */
'use strict';

require('dotenv').config();

if (!process.env.JWT_SECRET) {
  throw new Error('[api-gateway] JWT_SECRET environment variable is required but not set');
}

module.exports = {
  /** TCP port the Express server listens on. */
  port: parseInt(process.env.PORT, 10) || 3100,

  /** Runtime environment — affects log verbosity and error detail. */
  nodeEnv: process.env.NODE_ENV || 'development',

  /** Secret used to sign and verify all JWTs issued by this gateway. */
  jwtSecret: process.env.JWT_SECRET,

  /** Base URLs of each downstream microservice. */
  services: {
    order:        process.env.ORDER_SERVICE_URL        || 'http://localhost:3001',
    inventory:    process.env.INVENTORY_SERVICE_URL    || 'http://localhost:3002',
    payment:      process.env.PAYMENT_SERVICE_URL      || 'http://localhost:3003',
    notification: process.env.NOTIFICATION_SERVICE_URL || 'http://localhost:3004',
    search:       process.env.SEARCH_SERVICE_URL       || 'http://localhost:3005',
  },

  /** ioredis connection string for the rate-limiter. */
  redis: {
    url: process.env.REDIS_URL || 'redis://localhost:6379',
  },

  /** Sliding-window rate-limit parameters (overridable via env). */
  rateLimit: {
    windowMs: parseInt(process.env.RATE_LIMIT_WINDOW_MS, 10) || 60000,
    max:      parseInt(process.env.RATE_LIMIT_MAX, 10)        || 100,
  },

  /** Allowed CORS origin for browser clients (the Vite dev server). */
  corsOrigin: process.env.CORS_ORIGIN || 'http://localhost:5173',
};
