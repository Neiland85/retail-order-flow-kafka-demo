import { randomUUID } from 'node:crypto';
import type { Pool } from 'pg';
import { describe, expect, it } from 'vitest';

import { createDatabasePool } from '../../src/infrastructure/database.js';

async function withRuntimePool(run: (pool: Pool) => Promise<void>): Promise<void> {
  const connectionString = process.env.TEST_DATABASE_URL;

  if (!connectionString) {
    throw new Error('TEST_DATABASE_URL is required');
  }

  const url = new URL(connectionString);

  if (
    url.pathname !== '/retail_orders_test' ||
    !['127.0.0.1', 'localhost'].includes(url.hostname)
  ) {
    throw new Error('Unsafe timeout test database');
  }

  const pool = createDatabasePool(connectionString);

  pool.on('error', (error) => {
    console.error(
      JSON.stringify({
        component: 'runtime-timeout-test',
        reason: error.message,
      }),
    );
  });

  try {
    const identity = await pool.query<{ name: string }>('SELECT current_database() AS name');

    expect(identity.rows[0]?.name).toBe('retail_orders_test');

    await run(pool);
  } finally {
    await pool.end();
  }
}

describe('PostgreSQL runtime timeout policy', () => {
  it('TMO-001: applies the expected session limits', async () => {
    await withRuntimePool(async (pool) => {
      const result = await pool.query(`
        SELECT
          current_setting('lock_timeout') AS lock_timeout,
          current_setting('statement_timeout') AS statement_timeout,
          current_setting('transaction_timeout') AS transaction_timeout,
          current_setting(
            'idle_in_transaction_session_timeout'
          ) AS idle_timeout
      `);

      expect(result.rows[0]).toEqual({
        lock_timeout: '1s',
        statement_timeout: '3s',
        transaction_timeout: '5s',
        idle_timeout: '2s',
      });

      console.log(
        JSON.stringify({
          scenario: 'TMO-001',
          status: 'PASS',
          ...result.rows[0],
        }),
      );
    });
  });

  it('TMO-002: interrupts prolonged lock contention', async () => {
    await withRuntimePool(async (pool) => {
      const key = randomUUID();
      const blocker = await pool.connect();

      try {
        await blocker.query('SELECT pg_advisory_lock(hashtextextended($1, 0))', [key]);

        const startedAt = performance.now();

        await expect(
          pool.query('SELECT pg_advisory_xact_lock(hashtextextended($1, 0))', [key]),
        ).rejects.toMatchObject({
          code: '55P03',
        });

        console.log(
          JSON.stringify({
            scenario: 'TMO-002',
            status: 'PASS',
            sqlstate: '55P03',
            durationMs: Math.round(performance.now() - startedAt),
          }),
        );
      } finally {
        blocker.release(true);
      }

      await expect(pool.query('SELECT 1 AS healthy')).resolves.toMatchObject({
        rows: [{ healthy: 1 }],
      });
    });
  });

  it('TMO-003: cancels prolonged SQL statements', async () => {
    await withRuntimePool(async (pool) => {
      const startedAt = performance.now();

      await expect(pool.query('SELECT pg_sleep(10)')).rejects.toMatchObject({
        code: '57014',
      });

      console.log(
        JSON.stringify({
          scenario: 'TMO-003',
          status: 'PASS',
          sqlstate: '57014',
          durationMs: Math.round(performance.now() - startedAt),
        }),
      );

      await expect(pool.query('SELECT 1 AS healthy')).resolves.toMatchObject({
        rows: [{ healthy: 1 }],
      });
    });
  });

  it('TMO-004: terminates transactions exceeding their budget', async () => {
    await withRuntimePool(async (pool) => {
      const client = await pool.connect();

      const onError = (error: Error) => {
        console.log(
          JSON.stringify({
            scenario: 'TMO-004',
            checkpoint: 'session_error',
            reason: error.message,
          }),
        );
      };

      client.on('error', onError);

      try {
        const startedAt = performance.now();

        await client.query('BEGIN');

        await expect(
          (async () => {
            await client.query('SELECT pg_sleep(2)');
            await client.query('SELECT pg_sleep(2)');
            await client.query('SELECT pg_sleep(2)');
          })(),
        ).rejects.toMatchObject({
          code: '25P04',
        });

        console.log(
          JSON.stringify({
            scenario: 'TMO-004',
            status: 'PASS',
            sqlstate: '25P04',
            durationMs: Math.round(performance.now() - startedAt),
          }),
        );
      } finally {
        client.off('error', onError);
        client.release(true);
      }

      await expect(pool.query('SELECT 1 AS healthy')).resolves.toMatchObject({
        rows: [{ healthy: 1 }],
      });
    });
  });
});
