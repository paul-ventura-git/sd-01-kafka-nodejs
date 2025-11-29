const { Kafka } = require('kafkajs');

function createKafkaClient(clientId) {
  return new Kafka({
    clientId,
    brokers: ['localhost:9092'] // tu broker local
  });
}

module.exports = { createKafkaClient };