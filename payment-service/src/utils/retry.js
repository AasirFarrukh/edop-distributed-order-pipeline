/**
 * payment-service/src/utils/retry.js
 *
 * Generic exponential backoff retry utility for the Payment Service.
 * Used to wrap payment-processor calls so transient failures (rate limits,
 * network blips) are retried automatically with progressively longer waits
 * before the saga is forced to compensate.
 *
 * Why jitter?
 * Without jitter all failed requests from concurrent consumers retry at
 * exactly the same moment, flooding the downstream service in waves — the
 * "thundering herd" problem. Adding a random 0–500 ms offset spreads retries
 * across time so the load on the payment processor is smoothed even when
 * many orders fail simultaneously.
 */
'use strict';

const logger = require('../utils/logger');

/**
 * Calls `fn` up to `maxAttempts` times with exponential backoff + jitter
 * between failures. Returns the first successful result.
 *
 * Delay formula (per retry, 0-indexed):
 *   delay = min(baseDelayMs × 2^attempt + jitter, maxDelayMs)
 *   jitter = Math.random() × 500   ← uniform 0–500 ms offset
 *
 * Example delays with defaults (baseDelayMs=1000):
 *   Retry 1: ~1000–1500 ms
 *   Retry 2: ~2000–2500 ms
 *   Retry 3: ~4000–4500 ms  (capped by maxDelayMs if exceeded)
 *
 * @param {() => Promise<*>} fn - Async function to retry. Must be idempotent
 *   or handle its own state, because it may be called multiple times.
 * @param {Object} [options]
 * @param {number} [options.maxAttempts=3]    - Total number of attempts
 *   (including the first). A value of 3 means 1 initial try + 2 retries.
 * @param {number} [options.baseDelayMs=1000] - Base delay in milliseconds
 *   for the first retry.
 * @param {number} [options.maxDelayMs=30000] - Hard ceiling on any single
 *   retry delay regardless of the exponential calculation.
 * @returns {Promise<*>} Resolves with the return value of the first
 *   successful `fn()` call.
 * @throws {Error} The error from the final failed attempt if all attempts
 *   are exhausted.
 */
async function exponentialBackoff(fn, options = {}) {
  const {
    maxAttempts = 3,
    baseDelayMs = 1000,
    maxDelayMs  = 30000,
  } = options;

  let lastError;

  for (let attempt = 0; attempt < maxAttempts; attempt++) {
    try {
      return await fn();
    } catch (err) {
      lastError = err;

      const attemptsRemaining = maxAttempts - attempt - 1;

      if (attemptsRemaining > 0) {
        const jitter    = Math.random() * 500;
        const delay     = Math.min(baseDelayMs * Math.pow(2, attempt) + jitter, maxDelayMs);
        const delayMs   = Math.round(delay);

        logger.warn('Attempt failed — retrying with exponential backoff', {
          attempt:           attempt + 1,
          maxAttempts,
          attemptsRemaining,
          delayMs,
          error:             err.message,
        });

        await new Promise((resolve) => setTimeout(resolve, delayMs));
      } else {
        logger.error('All retry attempts exhausted', {
          attempt: attempt + 1,
          maxAttempts,
          error:   err.message,
        });
      }
    }
  }

  throw lastError;
}

module.exports = { exponentialBackoff };
