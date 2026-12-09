import { randomUUID } from 'node:crypto';
import { performance } from 'node:perf_hooks';

import { describe, expect, it } from 'vitest';

import type { OrderCreated } from '../../src/domain/order-event.js';

import { StorageAttemptDeadlineError } from '../../src/infrastructure/connection-deadline.js';

import { PostgresOrderRepository } from '../../src/infrastructure/postgres-order-repository.js';

import {
  classifyStorageFailure,
  retryStorageOperation,
} from '../../src/infrastructure/storage-retry.js';

import { withTestDatabase } from '../helpers/test-database.js';

function createOrder(): OrderCreated {
  const id = randomUUID();

  return {
    eventId: `evt-${id}`,
    eventType: 'OrderCreated',
    occurredAt: new Date().toISOString(),
    data: {
      orderId: `ord-${id}`,
      customerId: 'synthetic-customer',
      currency: 'EUR',
      items: [
        {
          productId: 'synthetic-product',
          quantity: 2,
          unitPriceCents: 500,
        },
      ],
      totalCents: 1000,
    },
  };
}

describe('Transactional storage deadline', () => {
  it('DDL-011: preserves successful writes and persistent deduplication', async () => {
    await withTestDatabase(async ({ poolA, poolB }) => {
      const repository = new PostgresOrderRepository(poolA, 3000);

      const event = createOrder();

      await expect(repository.save(event)).resolves.toBe('processed');

      await expect(repository.save(event)).resolves.toBe('duplicate');

      const state = await poolB.query(`
        SELECT
          (SELECT count(*)::int FROM processed_events) AS inbox,
          (SELECT count(*)::int FROM orders) AS orders
      `);

      expect(state.rows).toEqual([{ inbox: 1, orders: 1 }]);

      console.log(
        JSON.stringify({
          scenario: 'DDL-011',
          persistedEvents: 1,
          persistedOrders: 1,
          duplicateWritePrevented: true,
          status: 'PASS',
        }),
      );
    });
  });

  it('DDL-012: discards an expired transaction without automatically retrying', async () => {
    await withTestDatabase(async ({ poolA, poolB }) => {
      await poolB.query(`
        CREATE SEQUENCE ddl_attempt_counter START WITH 1;

        CREATE FUNCTION ddl_delay_order()
        RETURNS trigger
        LANGUAGE plpgsql
        AS $$
        BEGIN
          PERFORM nextval('ddl_attempt_counter');
          PERFORM pg_sleep(2);
          RETURN NEW;
        END;
        $$;

        CREATE TRIGGER ddl_delay_trigger
        BEFORE INSERT ON orders
        FOR EACH ROW
        EXECUTE FUNCTION ddl_delay_order();
      `);

      const original = await poolA.query<{
        pid: number;
      }>('SELECT pg_backend_pid() AS pid');

      const originalPid = original.rows[0]?.pid;

      expect(originalPid).toBeDefined();

      const repository = new PostgresOrderRepository(poolA, 800);

      const event = createOrder();

      let attempts = 0;
      let observedError: unknown;

      const started = performance.now();

      await expect(
        retryStorageOperation(
          async () => {
            attempts += 1;

            try {
              return await repository.save(event);
            } catch (error) {
              observedError = error;
              throw error;
            }
          },
          { maxAttempts: 3 },
        ),
      ).rejects.toBeInstanceOf(StorageAttemptDeadlineError);

      const localRejectionMs = Math.round(performance.now() - started);

      expect(attempts).toBe(1);

      expect(classifyStorageFailure(observedError)).not.toBe('transient');

      expect(poolA.totalCount).toBe(0);
      expect(poolA.idleCount).toBe(0);

      await expect
        .poll(
          async () => {
            const result = await poolB.query(
              `SELECT pid
             FROM pg_stat_activity
             WHERE pid = $1
               AND datname = current_database()`,
              [originalPid],
            );

            return result.rowCount;
          },
          {
            timeout: 8000,
            interval: 50,
          },
        )
        .toBe(0);

      const counter = await poolB.query(`
        SELECT last_value::int AS attempts, is_called
        FROM ddl_attempt_counter
      `);

      expect(counter.rows).toEqual([{ attempts: 1, is_called: true }]);

      const state = await poolB.query(`
        SELECT
          (SELECT count(*)::int FROM processed_events) AS inbox,
          (SELECT count(*)::int FROM orders) AS orders
      `);

      expect(state.rows).toEqual([{ inbox: 0, orders: 0 }]);

      console.log(
        JSON.stringify({
          scenario: 'DDL-012',
          localRejectionMs,
          configuredDeadlineMs: 800,
          applicationAttempts: attempts,
          databaseWriteAttempts: 1,
          originalBackendPresent: false,
          persistedEvents: 0,
          persistedOrders: 0,
          status: 'PASS',
        }),
      );

      await poolB.query(`
        DROP TRIGGER ddl_delay_trigger ON orders;
        DROP FUNCTION ddl_delay_order();
      `);

      const replacement = await poolA.query<{
        pid: number;
      }>('SELECT pg_backend_pid() AS pid');

      expect(replacement.rows[0]?.pid).toBeDefined();
      expect(replacement.rows[0]?.pid).not.toBe(originalPid);

      const recovery = new PostgresOrderRepository(poolA, 3000);

      await expect(recovery.save(event)).resolves.toBe('processed');

      await expect(recovery.save(event)).resolves.toBe('duplicate');

      const recovered = await poolB.query(`
        SELECT
          (SELECT count(*)::int FROM processed_events) AS inbox,
          (SELECT count(*)::int FROM orders) AS orders
      `);

      expect(recovered.rows).toEqual([{ inbox: 1, orders: 1 }]);

      console.log(
        JSON.stringify({
          scenario: 'DDL-012',
          checkpoint: 'controlled_recovery',
          originalPid,
          replacementPid: replacement.rows[0]?.pid,
          persistedEvents: 1,
          persistedOrders: 1,
          status: 'PASS',
        }),
      );
    });
  });
});
