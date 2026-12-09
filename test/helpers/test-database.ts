import { randomUUID } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import pg, { type Pool } from 'pg';

type TestContext = {
  poolA: Pool;
  poolB: Pool;
};

export async function withTestDatabase(
  run: (context: TestContext) => Promise<void>,
): Promise<void> {
  const connectionString = process.env.TEST_DATABASE_URL;

  if (!connectionString) {
    throw new Error('TEST_DATABASE_URL is required');
  }

  const url = new URL(connectionString);

  if (url.pathname !== '/retail_orders_test') {
    throw new Error('Integration tests require retail_orders_test');
  }

  const schema = `test_${randomUUID().replaceAll('-', '')}`;

  const admin = new pg.Pool({
    connectionString,
    connectionTimeoutMillis: 5000,
    max: 1,
  });

  const pools: Pool[] = [];
  let schemaCreated = false;

  try {
    const database = await admin.query<{ name: string }>('SELECT current_database() AS name');

    if (database.rows[0]?.name !== 'retail_orders_test') {
      throw new Error('Unsafe integration database');
    }

    await admin.query(`CREATE SCHEMA "${schema}"`);
    schemaCreated = true;

    const createPool = (): Pool =>
      new pg.Pool({
        connectionString,
        options: `-c search_path=${schema} -c statement_timeout=10000`,
        connectionTimeoutMillis: 5000,
        max: 4,
      });

    const poolA = createPool();
    pools.push(poolA);

    const poolB = createPool();
    pools.push(poolB);

    const migration = await Promise.all([
      readFile(new URL('../../migrations/001_transactional_inbox.sql', import.meta.url), 'utf8'),
      readFile(
        new URL('../../migrations/003_inbox_payload_verification.sql', import.meta.url),
        'utf8',
      ),
    ]).then((parts) => parts.join('\n'));

    await poolA.query(migration);

    await run({ poolA, poolB });
  } finally {
    try {
      await Promise.all(pools.map((pool) => pool.end()));
    } finally {
      try {
        if (schemaCreated) {
          await admin.query(`DROP SCHEMA "${schema}" CASCADE`);
        }
      } finally {
        await admin.end();
      }
    }
  }
}
