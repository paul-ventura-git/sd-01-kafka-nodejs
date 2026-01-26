const { createKafkaClient } = require('../../common/kafka');

const kafka = createKafkaClient('payments-service');
const consumer = kafka.consumer({ groupId: 'payments-group' });
const producer = kafka.producer();

/**
 * Payments Service
 * - Se suscribe a eventos "OrderCreated" en Kafka
 * - Procesa pagos (simulado)
 * - Publica eventos "PaymentProcessed" en Kafka
 * - Es un CONSUMER y PRODUCER en Kafka
 */
async function start() {
  await producer.connect();
  await consumer.connect();

  await consumer.subscribe({ topic: 'orders', fromBeginning: true });

  console.log('✅ Payments Service conectado a Kafka y suscrito a "orders"');

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const order = JSON.parse(message.value.toString());
      console.log('💳 Procesando pago para orden:', order);

      // Simulación de lógica de pago
      const paymentEvent = {
        paymentId: 'pay-' + order.orderId,
        orderId: order.orderId,
        userId: order.userId,
        amount: order.amount,
        status: 'APPROVED',
        processedAt: new Date().toISOString()
      };

      console.log('📤 Enviando PaymentProcessed a Kafka:', paymentEvent);

      await producer.send({
        topic: 'payments',
        messages: [{ value: JSON.stringify(paymentEvent) }]
      });
    }
  });
}

start().catch(err => {
  console.error('❌ Error en Payments Service', err);
  process.exit(1);
});