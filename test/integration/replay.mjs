import process from 'node:process';
import console from 'node:console';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { fileURLToPath } from 'node:url';
import { Kafka, logLevel } from 'kafkajs';
import { OrderProcessor } from '../../dist/src/application/order-processor.js';
import { OrderStore } from '../../dist/src/infrastructure/order-store.js';

const kafka = new Kafka({
  clientId: 'order-recovery-test',
  brokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','),
  logLevel: logLevel.ERROR,
});

async function consume(mode, topic, path) {
  const db = new DatabaseSync(path);
  const processor = new OrderProcessor(new OrderStore(db, topic));
  const consumer = kafka.consumer({
    groupId: topic,
    sessionTimeout: 8000,
    heartbeatInterval: 1000,
  });
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });
  await consumer.run({
    autoCommit: false,
    eachMessage: async ({ partition, message }) => {
      const result = processor.process(JSON.parse(message.value.toString()));
      console.log(JSON.stringify({ mode, offset: message.offset, status: result.status }));
      if (message.offset !== '0') process.exit(1);
      if (mode === 'crash') {
        // Deliberately terminate after the durable write, without acknowledging Kafka.
        process.exit(result.status === 'processed' ? 42 : 1);
      }
      if (result.status !== 'duplicate') process.exit(1);
      await consumer.commitOffsets([{ topic, partition, offset: '1' }]);
      db.close();
      process.exit(0);
    },
  });
}

function runWorker(mode, topic, path, expectedExit) {
  const result = spawnSync(process.execPath, [fileURLToPath(import.meta.url), mode, topic, path], {
    stdio: 'inherit',
    timeout: 60000,
    killSignal: 'SIGKILL',
  });
  if (result.error) throw result.error;
  assert.equal(result.status, expectedExit, mode + ' worker exit code');
}

async function runScenario() {
  const topic = 'order-recovery-' + randomUUID();
  const directory = mkdtempSync(join(tmpdir(), 'kafka-replay-'));
  const path = join(directory, 'orders.sqlite');
  const admin = kafka.admin();
  const producer = kafka.producer();
  let created = false;
  try {
    await admin.connect();
    created = await admin.createTopics({
      topics: [{ topic, numPartitions: 1, replicationFactor: 1 }],
    });
    assert.ok(created, 'expected a fresh test topic');
    await producer.connect();
    const event = {
      eventId: 'evt-replay',
      eventType: 'OrderCreated',
      occurredAt: new Date().toISOString(),
      data: {
        orderId: 'ord-replay',
        customerId: 'synthetic',
        currency: 'EUR',
        items: [{ productId: 'sku', unitPriceCents: 500, quantity: 1 }],
        totalCents: 500,
      },
    };
    await producer.send({
      topic,
      messages: [{ key: event.eventId, value: JSON.stringify(event) }],
    });
    runWorker('crash', topic, path, 42);
    runWorker('recover', topic, path, 0);
    const offsets = await admin.fetchOffsets({ groupId: topic, topics: [topic] });
    assert.equal(offsets[0]?.partitions[0]?.offset, '1');
    const db = new DatabaseSync(path, { readOnly: true });
    try {
      const rows = db.prepare('SELECT payload FROM accepted_order_events').all();
      assert.equal(rows.length, 1);
      assert.deepEqual(JSON.parse(rows[0].payload), event);
    } finally {
      db.close();
    }
    console.log('PASS: replayed offset 0, committed offset 1, one durable order event.');
  } finally {
    try {
      if (created) await admin.deleteTopics({ topics: [topic] });
    } finally {
      await Promise.all([producer.disconnect(), admin.disconnect()]);
      rmSync(directory, { recursive: true, force: true });
    }
  }
}

if (process.argv[2]) await consume(...process.argv.slice(2));
else await runScenario();
