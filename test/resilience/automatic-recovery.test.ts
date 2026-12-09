import { createTestTopicLease } from '../helpers/test-topic-lease.js';
import { randomUUID } from 'node:crypto';
import pg from 'pg';
import { describe, expect, it } from 'vitest';

import type { OrderCreated } from '../../src/domain/order-event.js';
import { OrderProcessor } from '../../src/application/order-processor.js';
import { PostgresOrderRepository } from '../../src/infrastructure/postgres-order-repository.js';
import { createOrderMessageHandler } from '../../src/infrastructure/kafka-order-handler.js';
import { classifyStorageFailure } from '../../src/infrastructure/storage-retry.js';
import { kafka } from '../../src/infrastructure/kafka.js';
import { withTestDatabase } from '../helpers/test-database.js';
import { createTcpFaultProxy } from '../helpers/tcp-fault-proxy.js';

type Outcome = { ok: true } | { ok: false; error: unknown };

describe('INC-001: automatic storage recovery', () => {
  it('RES-004: recovers connectivity without restarting the consumer', async () => {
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
        throw new Error('Unsafe database target');
      }

      const identity = await poolA.query<{ schema: string }>('SELECT current_schema() AS schema');

      const schema = identity.rows[0]?.schema;

      if (!schema || !/^test_[a-f0-9]{32}$/.test(schema)) {
        throw new Error('Unsafe test schema');
      }

      const identifier = randomUUID();
      const topic = `res-004-${identifier}`;
      const groupId = `res-004-group-${identifier}`;

      const proxy = await createTcpFaultProxy(url.hostname, Number(url.port || '5432'));

      url.hostname = '127.0.0.1';
      url.port = String(proxy.port);

      const faultPool = new pg.Pool({
        connectionString: url.toString(),
        options: `-c search_path=${schema} -c statement_timeout=10000`,
        connectionTimeoutMillis: 1000,
        max: 1,
      });

      faultPool.on('error', (error) => {
        console.log(
          JSON.stringify({
            scenario: 'RES-004',
            checkpoint: 'database_connection_error',
            reason: error.message,
          }),
        );
      });

      const admin = kafka.admin();
      const producer = kafka.producer();

      const consumer = kafka.consumer({
        groupId,
        sessionTimeout: 8000,
        heartbeatInterval: 1000,
      });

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
              productId: 'sku-automatic-recovery',
              quantity: 2,
              unitPriceCents: 750,
            },
          ],
          totalCents: 1500,
        },
      };

      let storageAttempts = 0;
      let handlerInvocations = 0;
      let commitCalls = 0;
      let heartbeatCalls = 0;
      const topicLease = createTestTopicLease(admin, topic);

      const retries: number[] = [];

      const repository = new PostgresOrderRepository(faultPool);

      const processor = new OrderProcessor({
        save: (orderEvent) => {
          storageAttempts += 1;
          return repository.save(orderEvent);
        },
      });

      let finish!: (outcome: Outcome) => void;

      const completed = new Promise<Outcome>((resolve) => {
        finish = resolve;
      });

      let timer: ReturnType<typeof setTimeout> | undefined;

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

        await producer.send({
          topic,
          messages: [
            {
              key: event.eventId,
              value: JSON.stringify(event),
            },
          ],
        });

        const handler = createOrderMessageHandler(
          processor,
          {
            commitOffsets: async (offsets) => {
              commitCalls += 1;
              await consumer.commitOffsets(offsets);
            },
          },
          undefined,
          {
            maxAttempts: 3,
            baseDelayMs: 100,
            maxDelayMs: 1000,
            random: () => 0.5,

            onRetry: async (notice) => {
              retries.push(notice.attempt);

              expect(classifyStorageFailure(notice.error)).toBe('transient');

              expect(commitCalls).toBe(0);

              const offsets = await admin.fetchOffsets({
                groupId,
                topics: [topic],
                resolveOffsets: false,
              });

              expect(offsets[0]?.partitions[0]?.offset).toBe('-1');

              const state = await poolA.query(`
                SELECT
                  (SELECT COUNT(*) FROM processed_events)::int AS events,
                  (SELECT COUNT(*) FROM orders)::int AS orders
              `);

              expect(state.rows[0]).toEqual({
                events: 0,
                orders: 0,
              });

              console.log(
                JSON.stringify({
                  scenario: 'RES-004',
                  checkpoint: 'storage_retry',
                  attempt: notice.attempt,
                  nextAttempt: notice.nextAttempt,
                  delayMs: notice.delayMs,
                  error: String(notice.error),
                  committedOffset: '-1',
                  ...state.rows[0],
                }),
              );

              if (notice.attempt === 2) {
                proxy.restore();

                console.log(
                  JSON.stringify({
                    scenario: 'RES-004',
                    checkpoint: 'database_connectivity_restored',
                  }),
                );
              }
            },
          },
        );

        await consumer.connect();
        await consumer.subscribe({ topic, fromBeginning: true });

        await consumer.run({
          autoCommit: false,

          eachMessage: async (payload) => {
            handlerInvocations += 1;

            try {
              expect(payload.message.offset).toBe('0');

              await handler({
                ...payload,
                heartbeat: async () => {
                  heartbeatCalls += 1;
                  await payload.heartbeat();
                },
              });

              finish({ ok: true });
            } catch (error) {
              finish({ ok: false, error });
            }
          },
        });

        const timeout = new Promise<never>((_, reject) => {
          timer = setTimeout(() => {
            reject(new Error('Automatic recovery timed out'));
          }, 20000);
        });

        const outcome = await Promise.race([completed, timeout]);

        if (!outcome.ok) {
          throw outcome.error;
        }

        expect(handlerInvocations).toBe(1);
        expect(storageAttempts).toBe(3);
        expect(retries).toEqual([1, 2]);
        expect(heartbeatCalls).toBe(4);
        expect(commitCalls).toBe(1);

        expect(processor.metrics).toEqual({
          received: 1,
          processed: 1,
          rejected: 0,
          duplicates: 0,
          failed: 0,
        });

        const offsets = await admin.fetchOffsets({
          groupId,
          topics: [topic],
          resolveOffsets: false,
        });

        expect(offsets[0]?.partitions[0]?.offset).toBe('1');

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
            scenario: 'RES-004',
            status: 'PASS',
            handlerInvocations,
            storageAttempts,
            retries: retries.length,
            heartbeatCalls,
            commitCalls,
            committedOffset: '1',
            persistedEvents: inbox.rowCount,
            persistedOrders: orders.rowCount,
            metrics: processor.metrics,
          }),
        );
      } finally {
        if (timer) clearTimeout(timer);

        try {
          await consumer.disconnect();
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
      }
    });
  });
});
