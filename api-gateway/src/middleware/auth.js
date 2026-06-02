/**
 * api-gateway/src/middleware/auth.js
 *
 * JWT authentication middleware for the API Gateway.
 * Extracts the Bearer token from the Authorization header, verifies it using
 * the JWT_SECRET environment variable, and attaches the decoded payload to
 * req.user so downstream handlers and proxied services can trust the identity.
 *
 * Public paths listed in PUBLIC_PATHS are allowed through without a token —
 * this covers the token-issuance endpoint itself and the two management
 * endpoints (/health, /metrics) that monitoring infrastructure calls without
 * credentials.
 */
'use strict';

const jwt    = require('jsonwebtoken');
const config = require('../config');
const logger = require('../utils/logger');

/**
 * Set of `"METHOD /path"` strings that bypass JWT verification.
 * Checked with an O(1) lookup on every request.
 * @type {Set<string>}
 */
const PUBLIC_PATHS = new Set([
  'POST /api/auth/token',
  'GET /health',
  'GET /metrics',
]);

/**
 * Returns true if the request targets a public path that should bypass auth.
 *
 * @param {import('express').Request} req - Incoming Express request.
 * @returns {boolean} Whether this request should skip JWT verification.
 */
function isPublicPath(req) {
  return PUBLIC_PATHS.has(`${req.method} ${req.path}`);
}

/**
 * Express middleware that enforces JWT authentication on all non-public routes.
 *
 * Flow:
 *  1. If the path is in PUBLIC_PATHS, call next() immediately.
 *  2. Expect an `Authorization: Bearer <token>` header — return 401 if absent.
 *  3. Verify the token with jwt.verify() — return 401 if invalid or expired.
 *  4. Attach the decoded payload to req.user and call next().
 *
 * @param {import('express').Request}      req
 * @param {import('express').Response}     res
 * @param {import('express').NextFunction} next
 * @returns {void}
 */
function authMiddleware(req, res, next) {
  if (isPublicPath(req)) {
    return next();
  }

  const authHeader = req.headers['authorization'];
  if (!authHeader || !authHeader.startsWith('Bearer ')) {
    logger.warn('Request rejected — no token provided', { path: req.path, method: req.method });
    return res.status(401).json({ error: 'No token provided' });
  }

  const token = authHeader.slice(7); // strip the "Bearer " prefix

  try {
    req.user = jwt.verify(token, config.jwtSecret);
    next();
  } catch (err) {
    logger.warn('Request rejected — invalid token', { path: req.path, reason: err.message });
    return res.status(401).json({ error: 'Invalid token' });
  }
}

module.exports = authMiddleware;
