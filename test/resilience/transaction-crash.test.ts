import { createTestTopicLease } from '../helpers/test-topic-lease.js';
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';

import { describe, expect, it } from 'vitest';

import type { OrderCreated } from '../../src/domain/order-event.js';
import { kafka } from '../../src/infrastructure/kafka.js';
import { withTestDatabase } from '../helpers/test-database.js';

async function waitFor<T>(probe: () => Promise<T | undefined>, description: string): Promise<T> {
  const deadline = Date.now() + 15000;

  while (Date.now() < deadline) {
    const result = await probe();

    if (result !== undefined) {
      return result;
    }

    await delay(50);
  }

  throw new Error(`Timed out: ${description}`);
}

function startWorker(
  mode: 'crash' | 'recover-new',
  topic: string,
  groupId: string,
  schema: string,
) {
  const worker = fileURLToPath(
    new URL('../../dist/test/helpers/kafka-recovery-worker.js', import.meta.url),
  );

  const child = spawn(process.execPath, [worker, mode, topic, groupId, schema], {
    stdio: 'inherit',
    env: process.env,
  });

  let timedOut = false;
  let spawnError: Error | undefined;

  const timer = setTimeout(() => {
    timedOut = true;
    child.kill('SIGKILL');
  }, 35000);

  child.once('error', (error) => {
    spawnError = error;
  });

  const completed = new Promise((resolve) => {
    child.once('close', (code, signal) => {
      clearTimeout(timer);

      resolve({
        code,
        signal,
        timedOut,
        error: spawnError,
      });
    });
  });

  return {
    child,
    completed,

    async stop() {
      if (child.exitCode === null && child.signalCode === null) {
        child.kill('SIGKILL');
      }

      await completed;
    },
  };
}

describe('INC-001: active transaction crash', () => {
  it('RES-003: rolls back an interrupted transaction and replays the event', async () => {
    await withTestDatabase(async ({ poolA, poolB }) => {
      const identifier = randomUUID();
      const topic = `res-003-${identifier}`;
      const groupId = `res-003-group-${identifier}`;

      const identity = await poolA.query<{ schema: string }>('SELECT current_schema() AS schema');

      const schema = identity.rows[0]?.schema;

      if (!schema || !/^test_[a-f0-9]{32}$/.test(schema)) {
        throw new Error('Unsafe test schema');
      }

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
              productId: 'sku-transaction-crash',
              quantity: 1,
              unitPriceCents: 500,
            },
          ],
          totalCents: 500,
        },
      };

      const admin = kafka.admin();
      const producer = kafka.producer();

      const topicLease = createTestTopicLease(admin, topic);

      const counts = async () => {
        const result = await poolB.query(`
          SELECT
            (SELECT COUNT(*) FROM processed_events)::int AS events,
            (SELECT COUNT(*) FROM orders)::int AS orders
        `);

        return result.rows[0];
      };

      try {
        await poolA.query(`
          CREATE FUNCTION block_order_write()
          RETURNS trigger
          LANGUAGE plpgsql
          AS $$
          BEGIN
            PERFORM pg_advisory_xact_lock(
              hashtextextended(TG_TABLE_SCHEMA, 0)
            );

            RETURN NEW;
          END;
          $$;

          CREATE TRIGGER transaction_crash_barrier
          BEFORE INSERT ON orders
          FOR EACH ROW
          EXECUTE FUNCTION block_order_write();
        `);

        await admin.connect();

        await topicLease.provision();

        expect(topicLease.owned).toBe(true);

        await producer.connect();

        const blocker = await poolA.connect();

        let backendPid: number | undefined;

        try {
          const blockerIdentity = await blocker.query<{
            pid: number;
          }>('SELECT pg_backend_pid() AS pid');

          const blockerPid = blockerIdentity.rows[0]?.pid;

          if (blockerPid === undefined) {
            throw new Error('Blocker PID unavailable');
          }

          await blocker.query('SELECT pg_advisory_lock(hashtextextended($1, 0))', [schema]);

          await producer.send({
            topic,
            messages: [
              {
                key: event.eventId,
                value: JSON.stringify(event),
              },
            ],
          });

          const worker = startWorker('crash', topic, groupId, schema);

          try {
            backendPid = await waitFor(async () => {
              if (worker.child.exitCode !== null || worker.child.signalCode !== null) {
                throw new Error('Worker exited before reaching transaction barrier');
              }

              const waiting = await poolB.query<{ pid: number }>(
                `
                  SELECT pid
                  FROM pg_stat_activity
                  WHERE datname = current_database()
                    AND wait_event_type = 'Lock'
                    AND wait_event = 'advisory'
                    AND $1::int = ANY(pg_blocking_pids(pid))
                `,
                [blockerPid],
              );

              return waiting.rows[0]?.pid;
            }, 'consumer waiting inside PostgreSQL transaction');

            expect(await counts()).toEqual({
              events: 0,
              orders: 0,
            });

            console.log(
              JSON.stringify({
                scenario: 'RES-003',
                checkpoint: 'active_transaction_blocked',
                workerPid: worker.child.pid,
                backendPid,
                visibleEvents: 0,
                visibleOrders: 0,
              }),
            );

            expect(worker.child.kill('SIGKILL')).toBe(true);

            expect(await worker.completed).toEqual({
              code: null,
              signal: 'SIGKILL',
              timedOut: false,
              error: undefined,
            });
          } finally {
            await worker.stop();
          }
        } finally {
          // Destroying this session also releases its advisory lock.
          blocker.release(true);
        }

        if (backendPid === undefined) {
          throw new Error('Interrupted backend was not identified');
        }

        await waitFor(async () => {
          const result = await poolB.query<{ active: boolean }>(
            `
              SELECT EXISTS (
                SELECT 1
                FROM pg_stat_activity
                WHERE pid = $1
              ) AS active
            `,
            [backendPid],
          );

          return result.rows[0]?.active === false ? true : undefined;
        }, 'interrupted PostgreSQL backend termination');

        expect(await counts()).toEqual({
          events: 0,
          orders: 0,
        });

        const failedOffsets = await admin.fetchOffsets({
          groupId,
          topics: [topic],
          resolveOffsets: false,
        });

        expect(failedOffsets[0]?.partitions[0]?.offset).toBe('-1');

        console.log(
          JSON.stringify({
            scenario: 'RES-003',
            checkpoint: 'transaction_rollback_verified',
            committedOffset: '-1',
            events: 0,
            orders: 0,
          }),
        );

        await poolA.query('DROP TRIGGER transaction_crash_barrier ON orders');

        const recovery = startWorker('recover-new', topic, groupId, schema);

        try {
          expect(await recovery.completed).toEqual({
            code: 0,
            signal: null,
            timedOut: false,
            error: undefined,
          });
        } finally {
          await recovery.stop();
        }

        const finalOffsets = await admin.fetchOffsets({
          groupId,
          topics: [topic],
          resolveOffsets: false,
        });

        expect(finalOffsets[0]?.partitions[0]?.offset).toBe('1');

        const inbox = await poolB.query('SELECT event_id, payload FROM processed_events');

        const orders = await poolB.query('SELECT order_id, source_event_id FROM orders');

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
            scenario: 'RES-003',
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
          await Promise.all([producer.disconnect(), admin.disconnect()]);
        }
      }
    });
  });
});
