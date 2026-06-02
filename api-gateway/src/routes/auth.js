/**
 * api-gateway/src/routes/auth.js
 *
 * Authentication routes for the API Gateway.
 * Provides a token-issuance endpoint that is intentionally exempt from the
 * JWT auth middleware — it is the only unauthenticated write endpoint in EDOP.
 * In production this endpoint would delegate to an identity provider; here it
 * issues tokens directly for development and integration testing.
 */
'use strict';

const { Router } = require('express');
const jwt    = require('jsonwebtoken');
const config = require('../config');
const logger = require('../utils/logger');

const router = Router();

/**
 * POST /api/auth/token
 *
 * Issues a signed JWT for the supplied userId.
 * The token is valid for 24 hours and carries { userId } as its payload.
 * No password or credential validation is performed — the caller is trusted
 * to have authenticated via an upstream identity provider in production.
 *
 * @param {import('express').Request}  req - Body must contain { userId: string }.
 * @param {import('express').Response} res - Returns { token, userId, expiresIn }.
 * @returns {void}
 */
router.post('/api/auth/token', (req, res) => {
  const { userId } = req.body;

  if (!userId) {
    return res.status(400).json({ error: 'userId is required' });
  }

  const token = jwt.sign({ userId }, config.jwtSecret, { expiresIn: '24h' });

  logger.info('Token issued', { userId });

  return res.json({ token, userId, expiresIn: '24h' });
});

module.exports = router;
