/**
 * inventory-service/src/db/connection.js
 *
 * Creates and exports a PostgreSQL connection pool for the Inventory Service.
 * All database access in this service must go through the `query` helper
 * exported here — never create ad-hoc Pool or Client instances elsewhere.
 * Pool configuration is read entirely from environment variables via
 * src/config/index.js so no credentials appear in source code.
 */
'use strict';

const { Pool } = require('pg');
const config = require('../config');

const pool = new Pool({
  host:     config.db.host,
  port:     config.db.port,
  user:     config.db.user,
  password: config.db.password,
  database: config.db.database,
});

pool.on('connect', () => {
  console.log('[inventory-service] PostgreSQL pool connected');
});

pool.on('error', (err) => {
  console.error('[inventory-service] Unexpected PostgreSQL pool error:', err.message);
});

/**
 * Executes a parameterised SQL query against the connection pool.
 *
 * @param {string} text   - SQL query string using $1, $2, … placeholders.
 * @param {Array}  params - Values to bind to the placeholders in order.
 * @returns {Promise<import('pg').QueryResult>} Resolved pg QueryResult.
 */
async function query(text, params) {
  return pool.query(text, params);
}

module.exports = { pool, query };
