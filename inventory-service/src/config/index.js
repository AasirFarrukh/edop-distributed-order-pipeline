/**
 * inventory-service/src/config/index.js
 *
 * Loads environment variables from .env via dotenv and exports a typed
 * configuration object for the Inventory Service. Import this module
 * throughout the service instead of reading process.env directly, so all
 * defaults are visible in one place and nothing is hardcoded.
 */
'use strict';

require('dotenv').config();

module.exports = {
  /** TCP port the Express server listens on. */
  port: parseInt(process.env.PORT, 10) || 3002,

  /** Runtime environment — affects log verbosity. */
  nodeEnv: process.env.NODE_ENV || 'development',

  /** Service name used in structured log output and Prometheus default metrics. */
  serviceName: process.env.SERVICE_NAME || 'inventory-service',

  /** PostgreSQL connection parameters. */
  db: {
    host:     process.env.DB_HOST     || 'localhost',
    port:     parseInt(process.env.DB_PORT, 10) || 5432,
    user:     process.env.DB_USER     || 'postgres',
    password: process.env.DB_PASSWORD || 'root',
    database: process.env.DB_NAME     || 'edop',
  },

  /** KafkaJS connection parameters. KAFKA_BROKER supports a comma-separated list. */
  kafka: {
    brokers:  (process.env.KAFKA_BROKER || 'localhost:9092').split(','),
    clientId: process.env.KAFKA_CLIENT_ID || 'inventory-service',
    groupId:  process.env.KAFKA_GROUP_ID  || 'inventory-service-group',
  },

  /** ioredis connection string for the stock cache. */
  redis: {
    url: process.env.REDIS_URL || 'redis://localhost:6379',
  },
};
