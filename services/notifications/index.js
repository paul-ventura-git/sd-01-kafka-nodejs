const { createKafkaClient } = require('../../common/kafka');

const kafka = createKafkaClient('notifications-service');
const consumer = kafka.consumer({ groupId: 'notifications-group' });

/**
 * Notifications Service
 * - Se suscribe a eventos "PaymentProcessed" en Kafka
 * - Envía notificaciones a los usuarios (simulado con logs)
 * - Es un CONSUMER en Kafka
 */
async function start() {
  await consumer.connect();
  await consumer.subscribe({ topic: 'payments', fromBeginning: true });

  console.log('✅ Notifications Service conectado a Kafka y suscrito a "payments"');

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const payment = JSON.parse(message.value.toString());

      // Aquí iría la lógica real de notificación (email/SMS/push)
      console.log('📩 Enviando notificación al usuario:');
      console.log(
        `   → User ${payment.userId} | Orden ${payment.orderId} | Monto ${payment.amount} | Estado ${payment.status}`
      );
    }
  });
}

start().catch(err => {
  console.error('❌ Error en Notifications Service', err);
  process.exit(1);
});