import { DatabaseSync } from 'node:sqlite';
import { OrderStore } from './infrastructure/order-store.js';
import { OrderProcessor } from './application/order-processor.js';
import { kafka, topic } from './infrastructure/kafka.js';

const groupId = process.env.KAFKA_GROUP_ID ?? 'retail-order-processor';
const consumer = kafka.consumer({ groupId });
const db = new DatabaseSync(process.env.ORDER_DB_PATH ?? 'retail-orders.sqlite');
const processor = new OrderProcessor(new OrderStore(db, topic));

let shuttingDown = false;

async function shutdown(signal: string): Promise<void> {
  if (shuttingDown) return;
  shuttingDown = true;

  console.log(
    JSON.stringify({
      level: 'info',
      message: 'consumer_shutdown',
      signal,
      metrics: processor.metrics,
    }),
  );

  try {
    await consumer.disconnect();
    db.close();
    process.exit(0);
  } catch (error) {
    console.error('Consumer shutdown failed:', error);
    process.exit(1);
  }
}

process.on('SIGINT', () => void shutdown('SIGINT'));
process.on('SIGTERM', () => void shutdown('SIGTERM'));

try {
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });

  console.log(
    JSON.stringify({
      level: 'info',
      message: 'consumer_ready',
      topic,
      groupId,
    }),
  );

  await consumer.run({
    eachMessage: async ({ topic: messageTopic, partition, message }) => {
      let raw: unknown;

      try {
        if (!message.value) {
          raw = null;
        } else {
          raw = JSON.parse(message.value.toString('utf8')) as unknown;
        }
      } catch {
        raw = null;
      }

      const result = processor.process(raw);

      console.log(
        JSON.stringify({
          level: result.status === 'rejected' ? 'warn' : 'info',
          message: `order_${result.status}`,
          topic: messageTopic,
          partition,
          offset: message.offset,
          ...result,
          metrics: { ...processor.metrics },
        }),
      );
    },
  });
} catch (error) {
  console.error('Consumer failed to start:', error);
  await consumer.disconnect().catch(() => undefined);
  db.close();
  process.exitCode = 1;
}
