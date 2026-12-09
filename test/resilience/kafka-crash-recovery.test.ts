import { createTestTopicLease } from '../helpers/test-topic-lease.js';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { fileURLToPath } from 'node:url';

import { describe, expect, it } from 'vitest';

import type { OrderCreated } from '../../src/domain/order-event.js';
import { kafka } from '../../src/infrastructure/kafka.js';
import { withTestDatabase } from '../helpers/test-database.js';

type WorkerExit = {
  code: number | null;
  signal: NodeJS.Signals | null;
};

function runWorker(
  mode: 'crash' | 'recover',
  topic: string,
  groupId: string,
  schema: string,
): Promise<WorkerExit> {
  const worker = fileURLToPath(
    new URL('../../dist/test/helpers/kafka-recovery-worker.js', import.meta.url),
  );

  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [worker, mode, topic, groupId, schema], {
      stdio: 'inherit',
      env: process.env,
    });

    let timedOut = false;

    const timer = setTimeout(() => {
      timedOut = true;
      child.kill('SIGKILL');
    }, 35000);

    child.once('error', (error) => {
      clearTimeout(timer);
      reject(error);
    });

    child.once('close', (code, signal) => {
      clearTimeout(timer);

      if (timedOut) {
        reject(new Error(`${mode} worker timed out`));
        return;
      }

      resolve({ code, signal });
    });
  });
}

describe('INC-001: Kafka crash recovery', () => {
  it('RES-001: recovers after SQL commit without duplicating orders', async () => {
    await withTestDatabase(async ({ poolA }) => {
      const identifier = randomUUID();
      const topic = `res-001-${identifier}`;
      const groupId = `res-001-group-${identifier}`;

      const identity = await poolA.query<{ schema: string }>('SELECT current_schema() AS schema');

      const schema = identity.rows[0]?.schema;

      if (!schema) {
        throw new Error('Test schema unavailable');
      }

      const event: OrderCreated = {
        eventId: `evt-${identifier}`,
        eventType: 'OrderCreated',
        occurredAt: new Date().toISOString(),
        data: {
          orderId: `ord-${identifier}`,
          customerId: 'synthetic-customer',
          currency: 'EUR',
          items: [
            {
              productId: 'sku-recovery',
              quantity: 2,
              unitPriceCents: 1250,
            },
          ],
          totalCents: 2500,
        },
      };

      const admin = kafka.admin();
      const producer = kafka.producer();

      const topicLease = createTestTopicLease(admin, topic);

      try {
        await admin.connect();

        await topicLease.provision();

        expect(topicLease.owned).toBe(true);

        await producer.connect();

        await producer.send({
          topic,
          messages: [
            {
              key: event.eventId,
              value: JSON.stringify(event),
            },
          ],
        });

        const crashed = await runWorker('crash', topic, groupId, schema);

        expect(crashed).toEqual({
          code: null,
          signal: 'SIGKILL',
        });

        const beforeRecovery = await admin.fetchOffsets({
          groupId,
          topics: [topic],
          resolveOffsets: false,
        });

        expect(beforeRecovery[0]?.partitions[0]?.offset).toBe('-1');

        const afterCrash = await poolA.query(`
          SELECT
            (SELECT COUNT(*) FROM processed_events)::int AS events,
            (SELECT COUNT(*) FROM orders)::int AS orders
        `);

        expect(afterCrash.rows[0]).toEqual({
          events: 1,
          orders: 1,
        });

        console.log(
          JSON.stringify({
            scenario: 'RES-001',
            checkpoint: 'crash_verified',
            committedOffset: '-1',
            ...afterCrash.rows[0],
          }),
        );

        const recovered = await runWorker('recover', topic, groupId, schema);

        expect(recovered).toEqual({
          code: 0,
          signal: null,
        });

        const afterRecovery = await admin.fetchOffsets({
          groupId,
          topics: [topic],
          resolveOffsets: false,
        });

        expect(afterRecovery[0]?.partitions[0]?.offset).toBe('1');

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
            scenario: 'RES-001',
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
              console.warn('Test group cleanup failed:', error);
            });

            await topicLease.cleanup();
          }
        } finally {
          await Promise.all([producer.disconnect(), admin.disconnect()]);
        }
      }
    });
  });
});
