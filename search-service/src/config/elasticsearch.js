/**
 * search-service/src/config/elasticsearch.js
 *
 * Configures and exports the @elastic/elasticsearch client for the Search
 * Service, along with a helper that creates the 'edop_orders' index with its
 * field mapping the first time the service starts. All subsequent startups skip
 * index creation so the mapping is never accidentally reset.
 *
 * Security is disabled on the local Elasticsearch node (see CLAUDE.md), so no
 * TLS certificate or credentials are configured here. In production, set
 * ELASTICSEARCH_URL to an https:// endpoint and supply auth credentials.
 */
'use strict';

const { Client } = require('@elastic/elasticsearch');
const logger     = require('../utils/logger');

const INDEX_NAME = 'edop_orders';

/**
 * Shared Elasticsearch client instance for the Search Service.
 * The client manages its own connection pool and handles retries internally.
 * @type {import('@elastic/elasticsearch').Client}
 */
const client = new Client({
  node: process.env.ELASTICSEARCH_URL || 'http://localhost:9200',
});

/**
 * Creates the 'edop_orders' index with its field mapping if it does not already
 * exist. Safe to call on every startup — when the index exists the function
 * returns without modifying the mapping or any documents.
 *
 * Field notes:
 *   - orderId / userId / productId / status use `keyword` so they support exact
 *     filtering and aggregations without analysis.
 *   - productName uses `text` (analysed for full-text search) plus a `.keyword`
 *     sub-field for exact matching and sorting.
 *   - createdAt uses `date` so Kibana / Grafana time-series panels work without
 *     extra configuration.
 *
 * @returns {Promise<void>}
 */
async function createIndexIfNotExists() {
  const exists = await client.indices.exists({ index: INDEX_NAME });

  if (exists) {
    logger.info(`Elasticsearch index already exists`, { index: INDEX_NAME });
    return;
  }

  await client.indices.create({
    index: INDEX_NAME,
    mappings: {
      properties: {
        orderId:     { type: 'keyword' },
        userId:      { type: 'keyword' },
        productId:   { type: 'keyword' },
        productName: {
          type:   'text',
          fields: { keyword: { type: 'keyword' } },
        },
        status:     { type: 'keyword' },
        totalPrice: { type: 'float' },
        quantity:   { type: 'integer' },
        createdAt:  { type: 'date' },
      },
    },
  });

  logger.info(`Elasticsearch index created`, { index: INDEX_NAME });
}

module.exports = { client, createIndexIfNotExists, INDEX_NAME };
