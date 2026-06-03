/**
 * search-service/src/routes/search.js
 *
 * Express router for order search endpoints.
 * Mounted at /search in src/index.js. All routes are public — the API Gateway
 * proxies unauthenticated requests to this service for internal dashboards and
 * the EDOP frontend search bar.
 */
'use strict';

const { Router } = require('express');
const { search } = require('../controllers/searchController');

const router = Router();

/**
 * GET /search
 * Full-text fuzzy search across indexed order documents.
 * Query params: q (required), status (optional filter), limit (optional, default 10, max 50).
 *
 * @see searchController.search for full parameter and response documentation.
 */
router.get('/search', search);

module.exports = router;
