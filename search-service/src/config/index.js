/**
 * search-service/src/config/index.js
 *
 * Loads environment variables from .env via dotenv and exports a typed
 * configuration object for the Search Service. Import this module throughout
 * the service instead of reading process.env directly.
 */
'use strict';

require('dotenv').config();

module.exports = {
  port:             parseInt(process.env.PORT, 10) || 3005,
  nodeEnv:          process.env.NODE_ENV || 'development',
  serviceName:      process.env.SERVICE_NAME || 'search-service',
  elasticsearchUrl: process.env.ELASTICSEARCH_URL || 'http://localhost:9200',
  kafka: {
    brokers:  (process.env.KAFKA_BROKER || 'localhost:9092').split(','),
    clientId: process.env.KAFKA_CLIENT_ID || 'search-service',
    groupId:  process.env.KAFKA_GROUP_ID  || 'search-service-group',
  },
};
