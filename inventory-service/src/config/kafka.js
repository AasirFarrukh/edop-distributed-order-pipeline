/**
 * inventory-service/src/config/kafka.js
 *
 * Configures and exports the KafkaJS client for the Inventory Service, along
 * with helpers for acquiring a producer or consumer. Call connectProducer()
 * once at startup and hold the reference; call createConsumer() for each topic
 * group you need to subscribe to. Both callers are responsible for
 * disconnecting in their shutdown handlers to allow graceful rebalances.
 *
 * Producer usage — publish reservation events after stock updates:
 *   const producer = await connectProducer();
 *   await producer.send({ topic, messages: [{ value: JSON.stringify(event) }] });
 *
 * Consumer usage — react to order.created and order.inventory.rollback:
 *   const consumer = createConsumer(config.kafka.groupId);
 *   await consumer.connect();
 *   await consumer.subscribe({ topic, fromBeginning: false });
 *   await consumer.run({ eachMessage: async ({ message }) => { ... } });
 */
'use strict';

const { Kafka } = require('kafkajs');
const config = require('./index');

/**
 * Shared KafkaJS client instance for the Inventory Service.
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
