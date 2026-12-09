import { createTestTopicLease } from '../helpers/test-topic-lease.js';
import { randomUUID } from 'node:crypto';
import pg from 'pg';
import { describe, expect, it } from 'vitest';

import type { OrderCreated } from '../../src/domain/order-event.js';
import { OrderProcessor } from '../../src/application/order-processor.js';
import { PostgresOrderRepository } from '../../src/infrastructure/postgres-order-repository.js';
import { createOrderMessageHandler } from '../../src/infrastructure/kafka-order-handler.js';
import { kafka } from '../../src/infrastructure/kafka.js';
import { withTestDatabase } from '../helpers/test-database.js';
import { createTcpFaultProxy } from '../helpers/tcp-fault-proxy.js';

type Outcome = { ok: true; offset: string } | { ok: false; offset: string; error: unknown };

async function consumeOnce(
  topic: string,
  groupId: string,
  processor: OrderProcessor,
): Promise<Outcome> {
  const consumer = kafka.consumer({
    groupId,
    sessionTimeout: 8000,
    heartbeatInterval: 1000,
  });

  let finish!: (outcome: Outcome) => void;

  const completed = new Promise<Outcome>((resolve) => {
    finish = resolve;
  });

  let timer: ReturnType<typeof setTimeout> | undefined;

  try {
    await consumer.connect();
    await consumer.subscribe({ topic, fromBeginning: true });

    const handler = createOrderMessageHandler(processor, consumer);

    await consumer.run({
      autoCommit: false,

      eachMessage: async (payload) => {
        const offset = payload.message.offset;

        try {
          await handler(payload);
          finish({ ok: true, offset });
        } catch (error) {
          finish({ ok: false, offset, error });
        }
      },
    });

    const timeout = new Promise<never>((_, reject) => {
      timer = setTimeout(() => {
        reject(new Error('Consumer observation timed out'));
      }, 20000);
    });

    return await Promise.race([completed, timeout]);
  } finally {
    if (timer) clearTimeout(timer);
    await consumer.disconnect();
  }
}

describe('INC-001: database connectivity resilience', () => {
  it('RES-002: preserves unacknowledged events during a database outage', async () => {
    await withTestDatabase(async ({ poolA }) => {
      const connectionString = process.env.TEST_DATABASE_URL;

      if (!connectionString) {
        throw new Error('TEST_DATABASE_URL is required');
      }

      const url = new URL(connectionString);

      if (
        url.pathname !== '/retail_orders_test' ||
        !['127.0.0.1', 'localhost'].includes(url.hostname)
      ) {
        throw new Error('Unsafe database outage test target');
      }

      const identity = await poolA.query<{ schema: string }>('SELECT current_schema() AS schema');

      const schema = identity.rows[0]?.schema;

      if (!schema || !/^test_[a-f0-9]{32}$/.test(schema)) {
        throw new Error('Unsafe test schema');
      }

      const proxy = await createTcpFaultProxy(url.hostname, Number(url.port || '5432'));

      url.hostname = '127.0.0.1';
      url.port = String(proxy.port);

      const faultPool = new pg.Pool({
        connectionString: url.toString(),
        options: `-c search_path=${schema} -c statement_timeout=10000`,
        connectionTimeoutMillis: 5000,
        max: 1,
      });

      faultPool.on('error', (error) => {
        console.log(
          JSON.stringify({
            scenario: 'RES-002',
            checkpoint: 'database_connection_error',
            reason: error.message,
          }),
        );
      });

      const identifier = randomUUID();
      const topic = `res-002-${identifier}`;
      const groupId = `res-002-group-${identifier}`;

      const admin = kafka.admin();
      const producer = kafka.producer();

      const topicLease = createTestTopicLease(admin, topic);

      const event: OrderCreated = {
        eventId: `evt-${identifier}`,
        eventType: 'OrderCreated',
        occurredAt: new Date().toISOString(),
        data: {
          orderId: `ord-${identifier}`,
          customerId: 'synthetic',
          currency: 'EUR',
          items: [
            {
              productId: 'sku-outage',
              quantity: 1,
              unitPriceCents: 500,
            },
          ],
          totalCents: 500,
        },
      };

      try {
        const preflight = await faultPool.query(`
          SELECT
            current_database() AS database,
            current_schema() AS schema
        `);

        expect(preflight.rows[0]).toEqual({
          database: 'retail_orders_test',
          schema,
        });

        await admin.connect();

        await topicLease.provision();

        expect(topicLease.owned).toBe(true);

        await producer.connect();

        proxy.block();

        console.log(
          JSON.stringify({
            scenario: 'RES-002',
            checkpoint: 'database_connectivity_blocked',
          }),
        );

        await producer.send({
          topic,
          messages: [
            {
              key: event.eventId,
              value: JSON.stringify(event),
            },
          ],
        });

        const failedProcessor = new OrderProcessor(new PostgresOrderRepository(faultPool));

        const failed = await consumeOnce(topic, groupId, failedProcessor);

        expect(failed.ok).toBe(false);
        expect(failed.offset).toBe('0');
        expect(failedProcessor.metrics.failed).toBe(1);
        expect(failedProcessor.metrics.processed).toBe(0);

        if (failed.ok) {
          throw new Error('Expected database failure');
        }

        expect(failed.error).toBeInstanceOf(Error);

        expect(String(failed.error)).toMatch(/connection|ECONNRESET|ECONNREFUSED|socket|timeout/i);

        const failedOffsets = await admin.fetchOffsets({
          groupId,
          topics: [topic],
          resolveOffsets: false,
        });

        expect(failedOffsets[0]?.partitions[0]?.offset).toBe('-1');

        const failedState = await poolA.query(`
          SELECT
            (SELECT COUNT(*) FROM processed_events)::int AS events,
            (SELECT COUNT(*) FROM orders)::int AS orders
        `);

        expect(failedState.rows[0]).toEqual({
          events: 0,
          orders: 0,
        });

        console.log(
          JSON.stringify({
            scenario: 'RES-002',
            checkpoint: 'outage_verified',
            committedOffset: '-1',
            ...failedState.rows[0],
            error: String(failed.error),
          }),
        );

        proxy.restore();

        await faultPool.query('SELECT 1');

        console.log(
          JSON.stringify({
            scenario: 'RES-002',
            checkpoint: 'database_connectivity_restored',
          }),
        );

        const recoveredProcessor = new OrderProcessor(new PostgresOrderRepository(faultPool));

        const recovered = await consumeOnce(topic, groupId, recoveredProcessor);

        expect(recovered).toEqual({
          ok: true,
          offset: '0',
        });

        expect(recoveredProcessor.metrics.processed).toBe(1);
        expect(recoveredProcessor.metrics.failed).toBe(0);

        const finalOffsets = await admin.fetchOffsets({
          groupId,
          topics: [topic],
          resolveOffsets: false,
        });

        expect(finalOffsets[0]?.partitions[0]?.offset).toBe('1');

        const inbox = await poolA.query('SELECT event_id, payload FROM processed_events');

        const orders = await poolA.query('SELECT order_id, source_event_id FROM orders');

        expect(inbox.rows).toEqual([
          {
            event_id: event.eventId,
            payload: event,
          },
        ]);

        expect(orders.rows).toEqual([
          {
            order_id: event.data.orderId,
            source_event_id: event.eventId,
          },
        ]);

        console.log(
          JSON.stringify({
            scenario: 'RES-002',
            status: 'PASS',
            replayedOffset: '0',
            committedOffset: '1',
            persistedEvents: inbox.rowCount,
            persistedOrders: orders.rowCount,
          }),
        );
      } finally {
        try {
          if (topicLease.owned) {
            await admin.deleteGroups([groupId]).catch((error: unknown) => {
              console.warn('Group cleanup failed:', error);
            });

            await topicLease.cleanup();
          }
        } finally {
          try {
            await Promise.all([producer.disconnect(), admin.disconnect(), faultPool.end()]);
          } finally {
            await proxy.close();
          }
        }
      }
    });
  });
});
