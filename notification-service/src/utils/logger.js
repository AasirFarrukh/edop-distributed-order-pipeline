/**
 * notification-service/src/utils/logger.js
 *
 * Configures and exports the application-wide Winston logger for the
 * Notification Service. All log output is written to stdout in JSON format so
 * it can be collected and parsed by log aggregators (e.g. Loki, Elastic)
 * without additional configuration. The `service` field is populated from the
 * SERVICE_NAME environment variable so that log lines are easily filtered
 * per-service in a centralised dashboard.
 *
 * Use logger.info / logger.warn / logger.error throughout the service.
 * Never call console.log() in application code — route everything here so
 * log levels and output format stay consistent and controllable.
 */
'use strict';

const { createLogger, format, transports } = require('winston');

/**
 * Application-wide Winston logger for the Notification Service.
 * Each log entry is a JSON object with the fields:
 *   - timestamp  {string}  ISO-8601 timestamp added by Winston
 *   - level      {string}  'info' | 'warn' | 'error' | 'debug' etc.
 *   - service    {string}  Value of SERVICE_NAME env var (default 'notification-service')
 *   - message    {string}  The log message
 *   - ...spread  {any}     Any extra fields passed to the log call
 *
 * @type {import('winston').Logger}
 */
const logger = createLogger({
  level: process.env.LOG_LEVEL || 'info',
  format: format.combine(
    format.timestamp(),
    format.json(),
  ),
  defaultMeta: {
    service: process.env.SERVICE_NAME || 'notification-service',
  },
  transports: [
    new transports.Console(),
  ],
});

module.exports = logger;
