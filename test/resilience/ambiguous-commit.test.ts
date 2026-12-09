import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { describe, expect, it } from 'vitest';

import type { OrderCreated } from '../../src/domain/order-event.js';
import type { OrderWriteResult } from '../../src/application/order-repository.js';

import { createDatabasePool } from '../../src/infrastructure/database.js';
import { PostgresOrderRepository } from '../../src/infrastructure/postgres-order-repository.js';
import {
  classifyStorageFailure,
  retryStorageOperation,
} from '../../src/infrastructure/storage-retry.js';

import { StorageAttemptDeadlineError } from '../../src/infrastructure/connection-deadline.js';

import { withTestDatabase } from '../helpers/test-database.js';
import { createTcpFaultProxy } from '../helpers/tcp-fault-proxy.js';

type Outcome = { ok: true; result: OrderWriteResult } | { ok: false; error: unknown };

async function waitFor(probe: () => Promise<boolean>, description: string): Promise<void> {
  const deadline = performance.now() + 2500;

  while (performance.now() < deadline) {
    if (await probe()) return;

    await delay(25);
  }

  throw new Error(`Timed out: ${description}`);
}

describe('INC-001: ambiguous transaction commit', () => {
  it.each([
    {
      scenario: 'RES-006',
      title: 'RES-006: deduplicates a committed transaction whose response was lost',
      attemptTimeoutMs: undefined,
    },
    {
      scenario: 'RES-007',
      title: 'RES-007: preserves a committed transaction after the application deadline expires',
      attemptTimeoutMs: 4000,
    },
  ])('$title', async ({ scenario, attemptTimeoutMs }) => {
    await withTestDatabase(async ({ poolA, poolB }) => {
      const connectionString = process.env.TEST_DATABASE_URL;

      if (!connectionString) {
        throw new Error('TEST_DATABASE_URL is required');
      }

      const url = new URL(connectionString);

      if (
        url.pathname !== '/retail_orders_test' ||
        !['127.0.0.1', 'localhost'].includes(url.hostname)
      ) {
        throw new Error('Unsafe test database');
      }

      const identity = await poolA.query<{ schema: string }>('SELECT current_schema() AS schema');

      const schema = identity.rows[0]?.schema;

      if (!schema || !/^test_[a-f0-9]{32}$/.test(schema)) {
        throw new Error('Unsafe test schema');
      }

      const identifier = randomUUID();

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
              productId: 'sku-ambiguous-commit',
              quantity: 2,
              unitPriceCents: 1250,
            },
          ],
          totalCents: 2500,
        },
      };

      const proxy = await createTcpFaultProxy(url.hostname, Number(url.port || '5432'));

      url.hostname = '127.0.0.1';
      url.port = String(proxy.port);

      const pool = createDatabasePool(url.toString());

      pool.on('error', (error) => {
        console.log(
          JSON.stringify({
            scenario,
            checkpoint: 'pool_error',
            reason: error.message,
          }),
        );
      });

      let pending: Promise<Outcome> | undefined;
      let settled = false;
      let storageAttempts = 0;
      let writeStartedAt: number;
      let writeSettledAt = 0;

      async function prepareSession(): Promise<number> {
        const result = await pool.query<{
          pid: number;
          database: string;
          schema: string;
        }>(
          `
            SELECT
              pg_backend_pid() AS pid,
              current_database() AS database,
              set_config('search_path', $1, false) AS schema
          `,
          [schema],
        );

        const session = result.rows[0];

        if (!session) {
          throw new Error('Database session unavailable');
        }

        expect(session.database).toBe('retail_orders_test');
        expect(session.schema).toBe(schema);
        expect(pool.idleCount).toBe(1);

        return session.pid;
      }

      async function counts() {
        const result = await poolB.query(`
          SELECT
            (SELECT COUNT(*) FROM processed_events)::int AS events,
            (SELECT COUNT(*) FROM orders)::int AS orders
        `);

        return result.rows[0];
      }

      async function snapshot() {
        const result = await poolB.query(`
          SELECT
            p.event_id,
            p.payload,
            p.processed_at,
            o.order_id,
            o.created_at,
            o.total_cents
          FROM processed_events p
          JOIN orders o ON o.source_event_id = p.event_id
        `);

        return result.rows;
      }

      try {
        await poolA.query(`
          CREATE FUNCTION hold_commit_response()
          RETURNS trigger
          LANGUAGE plpgsql
          AS $$
          BEGIN
            PERFORM set_config('lock_timeout', '0', true);

            PERFORM pg_advisory_xact_lock(
              hashtextextended(TG_TABLE_SCHEMA, 0)
            );

            RETURN NEW;
          END;
          $$;

          CREATE CONSTRAINT TRIGGER ambiguous_commit_barrier
          AFTER INSERT ON orders
          DEFERRABLE INITIALLY DEFERRED
          FOR EACH ROW
          EXECUTE FUNCTION hold_commit_response();
        `);

        const originalPid = await prepareSession();
        const repository = new PostgresOrderRepository(pool, attemptTimeoutMs);

        const blocker = await poolA.connect();

        try {
          const blockerIdentity = await blocker.query<{
            pid: number;
          }>('SELECT pg_backend_pid() AS pid');

          const blockerPid = blockerIdentity.rows[0]?.pid;

          if (blockerPid === undefined) {
            throw new Error('Blocker PID unavailable');
          }

          await blocker.query('SELECT pg_advisory_lock(hashtextextended($1, 0))', [schema]);

          const write = () => {
            storageAttempts += 1;

            return repository.save(event);
          };

          writeStartedAt = performance.now();

          const operation =
            attemptTimeoutMs === undefined
              ? write()
              : retryStorageOperation(write, {
                  maxAttempts: 3,
                });

          pending = operation.then<Outcome, Outcome>(
            (result) => {
              writeSettledAt = performance.now();
              settled = true;
              return { ok: true, result };
            },
            (error: unknown) => {
              writeSettledAt = performance.now();
              settled = true;
              return { ok: false, error };
            },
          );

          await waitFor(async () => {
            if (settled) {
              throw new Error('Write completed before commit barrier');
            }

            const result = await poolB.query<{
              blocked: boolean;
            }>(
              `
                SELECT EXISTS (
                  SELECT 1
                  FROM pg_stat_activity
                  WHERE pid = $1
                    AND datname = current_database()
                    AND query = 'COMMIT'
                    AND wait_event_type = 'Lock'
                    AND wait_event = 'advisory'
                    AND $2::int = ANY(pg_blocking_pids(pid))
                ) AS blocked
              `,
              [originalPid, blockerPid],
            );

            return result.rows[0]?.blocked === true;
          }, 'COMMIT waiting at deferred trigger');

          expect(await counts()).toEqual({
            events: 0,
            orders: 0,
          });

          console.log(
            JSON.stringify({
              scenario,
              checkpoint: 'commit_barrier_reached',
              originalPid,
            }),
          );

          proxy.stall();

          const unlocked = await blocker.query<{
            unlocked: boolean;
          }>(
            `
              SELECT pg_advisory_unlock(
                hashtextextended($1, 0)
              ) AS unlocked
            `,
            [schema],
          );

          expect(unlocked.rows[0]?.unlocked).toBe(true);

          await waitFor(async () => {
            const state = await counts();

            return state?.events === 1 && state?.orders === 1;
          }, 'server-side transaction committed');

          expect(settled).toBe(false);

          console.log(
            JSON.stringify({
              scenario,
              checkpoint: 'server_committed_client_unaware',
              clientSettled: settled,
              events: 1,
              orders: 1,
            }),
          );
        } finally {
          blocker.release(true);
        }

        const originalState = await snapshot();

        expect(originalState).toHaveLength(1);
        expect(originalState[0]).toMatchObject({
          event_id: event.eventId,
          payload: event,
          order_id: event.data.orderId,
          total_cents: '2500',
        });

        if (!pending) {
          throw new Error('Write operation unavailable');
        }

        const outcome = await pending;

        expect(outcome.ok).toBe(false);

        if (outcome.ok) {
          throw new Error('Expected ambiguous commit failure');
        }

        expect(storageAttempts).toBe(1);

        if (attemptTimeoutMs === undefined) {
          expect(String(outcome.error)).toContain('Query read timeout');

          expect(classifyStorageFailure(outcome.error)).toBe('transient');
        } else {
          expect(outcome.error).toBeInstanceOf(StorageAttemptDeadlineError);

          expect(outcome.error).toMatchObject({
            timeoutMs: attemptTimeoutMs,
          });

          expect(classifyStorageFailure(outcome.error)).not.toBe('transient');
        }

        expect(writeSettledAt).toBeGreaterThan(writeStartedAt);

        expect(pool.totalCount).toBe(0);
        expect(pool.idleCount).toBe(0);

        expect(await counts()).toEqual({
          events: 1,
          orders: 1,
        });

        console.log(
          JSON.stringify({
            scenario,
            checkpoint: 'client_timeout_after_successful_commit',
            error: String(outcome.error),
            attemptTimeoutMs: attemptTimeoutMs ?? null,
            storageAttempts,
            observedElapsedMs: Math.round(writeSettledAt - writeStartedAt),
            poolConnections: pool.totalCount,
          }),
        );

        proxy.restore();

        const replacementPid = await prepareSession();

        expect(replacementPid).not.toBe(originalPid);

        await expect(repository.save(event)).resolves.toBe('duplicate');

        expect(await snapshot()).toEqual(originalState);

        expect(await counts()).toEqual({
          events: 1,
          orders: 1,
        });

        console.log(
          JSON.stringify({
            scenario,
            status: 'PASS',
            originalPid,
            replacementPid,
            retryResult: 'duplicate',
            storageAttemptsBeforeReplay: storageAttempts,
            attemptTimeoutMs: attemptTimeoutMs ?? null,
            persistedEvents: 1,
            persistedOrders: 1,
            originalStatePreserved: true,
          }),
        );
      } finally {
        proxy.restore();

        try {
          await pending;
          await pool.end();
        } finally {
          await proxy.close();
        }
      }
    });
  });
});
