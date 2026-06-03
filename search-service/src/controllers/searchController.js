/**
 * search-service/src/controllers/searchController.js
 *
 * HTTP controller for the search endpoint. Translates incoming query parameters
 * into an Elasticsearch bool query and returns matching order documents.
 *
 * Fuzzy matching strategy:
 *   - multi_match with fuzziness:2 is used across three fields
 *     (productName, orderId, userId) so a user can search by any identifier or
 *     by partial product name and still get results despite minor typos.
 *   - fuzziness:2 (explicit edit distance) gives consistent matching regardless
 *     of term length — AUTO would only allow edit distance 1 for 3–5 char terms,
 *     which is too strict for short product IDs and user names.
 *   - When a status filter is provided it is applied as a bool.filter term
 *     (exact keyword match) so it does not affect the relevance score of the
 *     multi_match clause. This lets users narrow results to e.g. 'FULFILLED'
 *     while still sorting by relevance within that subset.
 *   - Omitting q returns all documents (match_all), optionally filtered by status.
 */
'use strict';

const { client, INDEX_NAME }       = require('../config/elasticsearch');
const { searchRequestsTotal, searchDurationSeconds } = require('../metrics/prometheus');
const logger                       = require('../utils/logger');

const MAX_LIMIT = 50;

/**
 * Handles GET /search.
 *
 * Query parameters:
 *   q      {string}  Optional. Full-text search term applied across productName,
 *                    orderId, and userId with fuzziness 2. Omitting q returns all
 *                    documents (match_all), optionally narrowed by status.
 *   status {string}  Optional. Exact keyword filter (e.g. FULFILLED, FAILED,
 *                    CANCELLED, RECEIVED). No effect on relevance scores.
 *   limit  {number}  Optional. Maximum number of results to return (default 10,
 *                    capped at 50).
 *
 * Response 200:
 *   { results: [{ ...source, _score }], total: number, query: string }
 *
 * Response 500: { error: string }
 *
 * @param {import('express').Request}  req
 * @param {import('express').Response} res
 * @returns {Promise<void>}
 */
async function search(req, res) {
  const { q, status } = req.query;
  const limit = Math.min(parseInt(req.query.limit, 10) || 10, MAX_LIMIT);

  const stopTimer = searchDurationSeconds.startTimer();

  try {
    // No q → return all documents (optionally filtered by status).
    // With q → fuzzy multi_match across productName, orderId, userId.
    // fuzziness:2 is explicit (not AUTO) so short queries like 3-char IDs
    // still get edit-distance 2 instead of AUTO's edit-distance 1.
    // minimum_should_match:1 inside multi_match ensures at least one term
    // from a multi-word query contributes a match.
    let esQuery;
    if (!q) {
      esQuery = status
        ? { bool: { filter: [{ term: { status } }] } }
        : { match_all: {} };
    } else {
      const must = [{
        multi_match: {
          query:                q,
          fields:               ['productName', 'orderId', 'userId'],
          fuzziness:            2,
          minimum_should_match: 1,
        },
      }];
      const filter = status ? [{ term: { status } }] : [];
      esQuery = { bool: { must, filter } };
    }

    const response = await client.search({
      index: INDEX_NAME,
      size:  limit,
      query: esQuery,
    });

    const hits    = response.hits.hits;
    const total   = response.hits.total.value;
    const results = hits.map((hit) => ({ ...hit._source, _score: hit._score }));

    stopTimer();
    searchRequestsTotal.inc({ status: 'success' });

    logger.info('Search query executed', { q, status, limit, total });

    return res.json({ results, total, query: q });
  } catch (err) {
    stopTimer();
    searchRequestsTotal.inc({ status: 'error' });
    logger.error('Elasticsearch search failed', { q, error: err.message });
    return res.status(500).json({ error: err.message });
  }
}

module.exports = { search };
