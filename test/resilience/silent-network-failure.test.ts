import { randomUUID } from 'node:crypto';
import { describe, expect, it } from 'vitest';

import type { OrderCreated } from '../../src/domain/order-event.js';
import { createDatabasePool, DATABASE_LIMITS } from '../../src/infrastructure/database.js';
import { PostgresOrderRepository } from '../../src/infrastructure/postgres-order-repository.js';
import { classifyStorageFailure } from '../../src/infrastructure/storage-retry.js';

import { withTestDatabase } from '../helpers/test-database.js';
import { createTcpFaultProxy } from '../helpers/tcp-fault-proxy.js';

describe('INC-001: silent network failure', () => {
  it('RES-005: discards a stalled connection and recovers safely', async () => {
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
              productId: 'sku-silent-network',
              quantity: 1,
              unitPriceCents: 500,
            },
          ],
          totalCents: 500,
        },
      };

      const proxy = await createTcpFaultProxy(url.hostname, Number(url.port || '5432'));

      url.hostname = '127.0.0.1';
      url.port = String(proxy.port);

      const pool = createDatabasePool(url.toString());

      pool.on('error', (error) => {
        console.log(
          JSON.stringify({
            scenario: 'RES-005',
            checkpoint: 'pool_error',
            reason: error.message,
          }),
        );
      });

      let connectionsCreated = 0;

      pool.on('connect', () => {
        connectionsCreated += 1;
      });

      async function prepareSession() {
        const result = await pool.query<{
          pid: number;
          schema: string;
        }>(
          `
            SELECT
              pg_backend_pid() AS pid,
              set_config('search_path', $1, false) AS schema
          `,
          [schema],
        );

        expect(result.rows[0]?.schema).toBe(schema);

        return result.rows[0]?.pid;
      }

      try {
        const originalPid = await prepareSession();

        expect(originalPid).toBeDefined();
        expect(connectionsCreated).toBe(1);
        expect(pool.idleCount).toBe(1);

        const repository = new PostgresOrderRepository(pool);

        proxy.stall();

        const startedAt = performance.now();

        await expect(repository.save(event)).rejects.toThrow('Query read timeout');

        const durationMs = Math.round(performance.now() - startedAt);

        expect(pool.totalCount).toBe(0);
        expect(pool.idleCount).toBe(0);
        expect(connectionsCreated).toBe(1);

        expect(durationMs).toBeGreaterThanOrEqual(DATABASE_LIMITS.queryTimeoutMillis - 100);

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
            scenario: 'RES-005',
            checkpoint: 'stalled_connection_discarded',
            originalPid,
            durationMs,
            poolConnections: pool.totalCount,
            ...failedState.rows[0],
          }),
        );

        proxy.restore();

        const replacementPid = await prepareSession();

        expect(replacementPid).toBeDefined();
        expect(replacementPid).not.toBe(originalPid);
        expect(connectionsCreated).toBe(2);

        await expect(repository.save(event)).resolves.toBe('processed');

        await expect(repository.save(event)).resolves.toBe('duplicate');

        const finalState = await poolA.query(`
          SELECT
            (SELECT COUNT(*) FROM processed_events)::int AS events,
            (SELECT COUNT(*) FROM orders)::int AS orders
        `);

        expect(finalState.rows[0]).toEqual({
          events: 1,
          orders: 1,
        });

        expect(classifyStorageFailure(new Error('Query read timeout'))).toBe('transient');

        console.log(
          JSON.stringify({
            scenario: 'RES-005',
            status: 'PASS',
            originalPid,
            replacementPid,
            connectionsCreated,
            durationMs,
            ...finalState.rows[0],
          }),
        );
      } finally {
        try {
          await pool.end();
        } finally {
          await proxy.close();
        }
      }
    });
  });
});
