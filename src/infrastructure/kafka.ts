import { Kafka } from 'kafkajs';

const brokers = (process.env.KAFKA_BROKERS ?? 'localhost:9092')
  .split(',')
  .map((broker) => broker.trim())
  .filter(Boolean);

export const topic = process.env.KAFKA_TOPIC ?? 'retail.orders.v1';

export const kafka = new Kafka({
  clientId: 'retail-order-flow-demo',
  brokers,
  retry: {
    initialRetryTime: 300,
    retries: 5,
  },
});
