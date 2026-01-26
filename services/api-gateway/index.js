const express = require('express');
const { createKafkaClient } = require('../../common/kafka');

const app = express();
app.use(express.json());

const kafka = createKafkaClient('api-gateway-service');
const producer = kafka.producer();

/**
 * API Gateway Service
 * - Expone un endpoint HTTP para crear órdenes
 * - Publica eventos "OrderCreated" en Kafka
 * - Es un PRODUCER en Kafka
 */
async function start() {
  await producer.connect();
  console.log('✅ API Gateway conectado a Kafka');

  // Endpoint para crear una orden
  app.post('/orders', async (req, res) => {
    const { userId, amount } = req.body;

    const order = {
      orderId: Date.now().toString(),
      userId,
      amount,
      createdAt: new Date().toISOString()
    };

    console.log('📤 Enviando OrderCreated a Kafka:', order);

    await producer.send({
      topic: 'orders',
      messages: [{ value: JSON.stringify(order) }]
    });

    res.status(201).json({
      status: 'ok',
      order
    });
  });

  app.listen(3099, () => {
    console.log('🚪 API Gateway escuchando en http://localhost:3099');
    console.log('👉 POST http://localhost:3099/orders');
  });
}

start().catch(err => {
  console.error('❌ Error al iniciar API Gateway', err);
  process.exit(1);
});
