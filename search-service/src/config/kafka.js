/**
 * search-service/src/config/kafka.js
 *
 * Configures and exports the KafkaJS client for the Search Service, along
 * with helpers for acquiring a producer or consumer. The Search Service
 * is primarily a consumer — it listens for order lifecycle events to keep
 * its Elasticsearch index current. connectProducer() is included for
 * consistency should a reindex-trigger or dead-letter topic be needed.
 * Callers are responsible for disconnecting in their shutdown handlers.
 *
 * Consumer usage — react to order.created, order.fulfilled, order.cancelled:
 *   const consumer = createConsumer(config.kafka.groupId);
 *   await consumer.connect();
 *   await consumer.subscribe({ topic, fromBeginning: false });
 *   await consumer.run({ eachMessage: async ({ message }) => { ... } });
 */
'use strict';

const { Kafka } = require('kafkajs');
const config = require('./index');

/**
 * Shared KafkaJS client instance for the Search Service.
 * Producers and consumers created from this client inherit its clientId and
 * broker list, ensuring all connections are tagged consistently in Kafka logs.
 * @type {import('kafkajs').Kafka}
 */
const kafka = new Kafka({
  clientId: config.kafka.clientId,
  brokers:  config.kafka.brokers,
});

/**
 * Creates, connects, and returns a KafkaJS producer ready to send messages.
 * Hold the returned producer for the lifetime of the process and call
 * producer.disconnect() inside your SIGTERM / SIGINT handler.
 *
 * @returns {Promise<import('kafkajs').Producer>} A connected KafkaJS producer.
 */
async function connectProducer() {
  const producer = kafka.producer();
  await producer.connect();
  return producer;
}

/**
 * Creates (but does not connect) a KafkaJS consumer for the given group ID.
 * After calling this, you must call consumer.connect(), consumer.subscribe(),
 * and consumer.run() before any messages are processed. Call
 * consumer.disconnect() in your shutdown handler to commit offsets cleanly.
 *
 * @param {string} groupId - Kafka consumer group ID for offset tracking.
 * @returns {import('kafkajs').Consumer} An unconnected KafkaJS consumer.
 */
function createConsumer(groupId) {
  return kafka.consumer({ groupId });
}

module.exports = { kafka, connectProducer, createConsumer };
