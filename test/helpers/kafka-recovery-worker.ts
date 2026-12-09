import assert from 'node:assert/strict';
import { writeSync } from 'node:fs';
import pg from 'pg';

import { OrderProcessor } from '../../src/application/order-processor.js';
import { PostgresOrderRepository } from '../../src/infrastructure/postgres-order-repository.js';
import { createOrderMessageHandler } from '../../src/infrastructure/kafka-order-handler.js';
import { kafka } from '../../src/infrastructure/kafka.js';

const [mode, topic, groupId, schema] = process.argv.slice(2);
const connectionString = process.env.TEST_DATABASE_URL;

assert.ok(mode === 'crash' || mode === 'recover' || mode === 'recover-new');
assert.ok(typeof topic === 'string' && /^res-00[13]-/.test(topic));
assert.ok(typeof groupId === 'string' && /^res-00[13]-/.test(groupId));
assert.ok(schema && /^test_[a-f0-9]{32}$/.test(schema));
assert.ok(connectionString);
assert.equal(new URL(connectionString).pathname, '/retail_orders_test');

const pool = new pg.Pool({
  connectionString,
  options: `-c search_path=${schema} -c statement_timeout=10000`,
  connectionTimeoutMillis: 5000,
  max: 2,
});

const consumer = kafka.consumer({
  groupId,
  sessionTimeout: 8000,
  heartbeatInterval: 1000,
});

const processor = new OrderProcessor(new PostgresOrderRepository(pool));

type Outcome = { ok: true } | { ok: false; error: unknown };

let finish!: (outcome: Outcome) => void;

const completed = new Promise<Outcome>((resolve) => {
  finish = resolve;
});

try {
  const identity = await pool.query(`
    SELECT
      current_database() AS database,
      current_schema() AS schema
  `);

  assert.equal(identity.rows[0]?.database, 'retail_orders_test');
  assert.equal(identity.rows[0]?.schema, schema);

  const handler = createOrderMessageHandler(processor, consumer, async (result) => {
    if (mode === 'crash') {
      assert.equal(result.status, 'processed');

      writeSync(
        1,
        JSON.stringify({
          scenario: 'RES-001',
          checkpoint: 'sql_committed_before_kafka_offset',
          pid: process.pid,
          status: result.status,
        }) + '\n',
      );

      process.kill(process.pid, 'SIGKILL');

      await new Promise<never>(() => {});
    }

    assert.equal(result.status, mode === 'recover-new' ? 'processed' : 'duplicate');
  });

  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });

  await consumer.run({
    autoCommit: false,

    eachMessage: async (payload) => {
      try {
        assert.equal(payload.partition, 0);
        assert.equal(payload.message.offset, '0');

        await handler(payload);

        finish({ ok: true });
      } catch (error) {
        finish({ ok: false, error });
        throw error;
      }
    },
  });

  const outcome = await completed;

  if (!outcome.ok) {
    throw outcome.error;
  }
} finally {
  try {
    await consumer.disconnect();
  } finally {
    await pool.end();
  }
}
