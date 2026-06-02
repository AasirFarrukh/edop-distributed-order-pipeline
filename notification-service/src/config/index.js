/**
 * notification-service/src/config/index.js
 *
 * Loads environment variables from .env via dotenv and exports a typed
 * configuration object for the Notification Service. Import this module
 * throughout the service instead of reading process.env directly.
 */
'use strict';

require('dotenv').config();

module.exports = {
  port:        parseInt(process.env.PORT, 10) || 3004,
  nodeEnv:     process.env.NODE_ENV || 'development',
  serviceName: process.env.SERVICE_NAME || 'notification-service',
  kafka: {
    brokers:  (process.env.KAFKA_BROKER || 'localhost:9092').split(','),
    clientId: process.env.KAFKA_CLIENT_ID || 'notification-service',
    groupId:  process.env.KAFKA_GROUP_ID  || 'notification-service-group',
  },
};
