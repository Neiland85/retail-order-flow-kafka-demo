import assert from 'node:assert/strict';
import { randomBytes, randomUUID } from 'node:crypto';
import { readFile } from 'node:fs/promises';

import pg, { type Pool } from 'pg';
import { describe, it } from 'vitest';

import type { OrderCreated } from '../../src/domain/order-event.js';

import { PostgresOrderRepository } from '../../src/infrastructure/postgres-order-repository.js';

import { PostgresQuarantineRepository } from '../../src/infrastructure/postgres-quarantine-repository.js';

function hasCode(error: unknown, code: string): boolean {
  return typeof error === 'object' && error !== null && 'code' in error && error.code === code;
}

function createPool(url: URL): Pool {
  return new pg.Pool({
    connectionString: url.toString(),
    max: 1,
    connectionTimeoutMillis: 5000,
    statement_timeout: 10000,
  });
}

describe('SEC-008: permanent PostgreSQL runtime policy', () => {
  it('LP-007: preserves authorized operations and denies privilege escalation', async () => {
    const connectionString = process.env.TEST_DATABASE_URL;

    assert.ok(connectionString);

    const base = new URL(connectionString);

    assert.equal(base.pathname, '/retail_orders_test');
    assert.equal(base.port, '55432');
    assert.ok(['localhost', '127.0.0.1'].includes(base.hostname));

    const id = randomUUID().replaceAll('-', '');
    const database = `lp_${id}`;
    const role = `runtime_${id}`;
    const verifierRole = `verifier_${id}`;
    const password = randomBytes(32).toString('hex');

    const control = createPool(base);

    let owner: Pool | undefined;
    let runtime: Pool | undefined;

    let databaseCreated = false;
    let roleCreated = false;
    let verifierCreated = false;

    const failures: unknown[] = [];

    async function inventory() {
      const result = await control.query(
        `
        SELECT
          EXISTS (
            SELECT 1 FROM pg_database WHERE datname = $1
          ) AS database_exists,
          EXISTS (
            SELECT 1 FROM pg_roles WHERE rolname = $2
          ) AS role_exists
      `,
        [database, role],
      );

      return result.rows[0];
    }

    try {
      const identity = await control.query(`
        SELECT current_database() AS database,
               current_user AS role
      `);

      assert.equal(identity.rows[0].database, 'retail_orders_test');

      assert.equal(identity.rows[0].role, 'retail_app');

      assert.deepEqual(await inventory(), {
        database_exists: false,
        role_exists: false,
      });

      await control.query(`
        CREATE ROLE "${role}"
        LOGIN PASSWORD '${password}'
        NOSUPERUSER
        NOCREATEDB
        NOCREATEROLE
        NOREPLICATION
        NOBYPASSRLS
        NOINHERIT
      `);

      roleCreated = true;

      await control.query(`CREATE DATABASE "${database}"`);

      databaseCreated = true;

      const ownerUrl = new URL(base);
      ownerUrl.pathname = `/${database}`;

      owner = createPool(ownerUrl);

      const ownerPool = owner;

      for (const migration of [
        '001_transactional_inbox.sql',
        '002_event_quarantine.sql',
        '003_inbox_payload_verification.sql',
        '004_quarantine_payload_verification.sql',
      ]) {
        await ownerPool.query(
          await readFile(new URL(`../../migrations/${migration}`, import.meta.url), 'utf8'),
        );
      }

      const policy = await readFile(
        new URL('../../scripts/postgres-runtime-policy.sql', import.meta.url),
        'utf8',
      );

      async function applyPolicy(target: string) {
        const client = await ownerPool.connect();

        try {
          await client.query('BEGIN');

          await client.query(
            `
            SELECT
              set_config('clarity.target_database', $1, true),
              set_config('clarity.runtime_role', $2, true)
          `,
            [target, role],
          );

          await client.query(policy);
          await client.query('COMMIT');
        } catch (error) {
          await client.query('ROLLBACK');
          throw error;
        } finally {
          client.release();
        }
      }

      // Fail closed on a mismatched database target.

      await assert.rejects(
        () => applyPolicy('retail_orders'),
        (error) => hasCode(error, '22023'),
      );

      await applyPolicy(database);

      const verifierBefore = await control.query(
        'SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1) AS present',
        [verifierRole],
      );

      assert.equal(verifierBefore.rows[0].present, false);

      await control.query(`
        CREATE ROLE "${verifierRole}"
        NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
        NOREPLICATION NOBYPASSRLS NOINHERIT
      `);

      verifierCreated = true;

      const privacyPolicy = await readFile(
        new URL('../../scripts/postgres-payload-policy.sql', import.meta.url),
        'utf8',
      );

      const setup = await ownerPool.connect();

      try {
        await setup.query('BEGIN');

        await setup.query(
          `
          SELECT
            set_config('clarity.target_database', $1, true),
            set_config('clarity.runtime_role', $2, true),
            set_config('clarity.verifier_role', $3, true)
        `,
          [database, role, verifierRole],
        );

        await setup.query(privacyPolicy);

        await setup.query('COMMIT');
      } catch (error) {
        await setup.query('ROLLBACK');
        throw error;
      } finally {
        setup.release();
      }

      const runtimeUrl = new URL(ownerUrl);

      runtimeUrl.username = role;
      runtimeUrl.password = password;

      runtime = createPool(runtimeUrl);

      const runtimePool = runtime;

      const privileges = await runtimePool.query(`
        SELECT
          current_user AS role,
          current_database() AS database,
          rolsuper,
          rolcreatedb,
          rolcreaterole,
          rolreplication,
          rolbypassrls,
          has_database_privilege(
            current_user, current_database(), 'CONNECT'
          ) AS can_connect,
          has_database_privilege(
            current_user, current_database(), 'CREATE'
          ) AS can_create,
          has_database_privilege(
            current_user, current_database(), 'TEMP'
          ) AS can_temp
        FROM pg_roles
        WHERE rolname = current_user
      `);

      assert.deepEqual(privileges.rows[0], {
        role,
        database,
        rolsuper: false,
        rolcreatedb: false,
        rolcreaterole: false,
        rolreplication: false,
        rolbypassrls: false,
        can_connect: true,
        can_create: false,
        can_temp: false,
      });

      const repository = new PostgresOrderRepository(runtimePool, 8000);

      const quarantine = new PostgresQuarantineRepository(runtimePool, 8000);

      async function snapshot() {
        const result = await ownerPool.query(`
          SELECT
            (SELECT jsonb_agg(p ORDER BY event_id)
             FROM processed_events p) AS events,
            (SELECT jsonb_agg(o ORDER BY order_id)
             FROM orders o) AS orders,
            (SELECT jsonb_agg(q ORDER BY message_offset)
             FROM quarantined_events q) AS quarantine
        `);

        return result.rows[0];
      }

      const event: OrderCreated = {
        eventId: `evt-${id}`,
        eventType: 'OrderCreated',
        occurredAt: new Date().toISOString(),
        data: {
          orderId: `ord-${id}`,
          customerId: `customer-${id}`,
          currency: 'EUR',
          items: [
            {
              productId: 'product-example',
              quantity: 1,
              unitPriceCents: 24990,
            },
          ],
          totalCents: 24990,
        },
      };

      assert.equal(await repository.save(event), 'processed');

      const original = await snapshot();

      assert.equal(original.orders.length, 1);
      assert.equal(original.events.length, 1);
      assert.equal(original.orders[0].total_cents, 24990);

      assert.equal(await repository.save(event), 'duplicate');

      assert.deepEqual(await snapshot(), original);

      const conflict = structuredClone(event);
      conflict.data.customerId = 'conflicting-customer';

      await assert.rejects(() => repository.save(conflict), { name: 'EventIdentityConflictError' });

      assert.deepEqual(await snapshot(), original);

      const rejected = {
        consumerGroup: 'least-privilege-regression',
        topic: 'synthetic-order-events',
        partition: 0,
        offset: '0',
        reason: 'invalid_payload' as const,
        payload: Buffer.from([255, 0, 123]),
      };

      assert.equal(await quarantine.save(rejected), 'quarantined');

      const before = await snapshot();

      assert.equal(before.quarantine.length, 1);

      assert.equal(await quarantine.save(rejected), 'duplicate');

      assert.deepEqual(await snapshot(), before);

      // Verify the actual consumer startup SQL contract.

      await runtimePool.query('SELECT 1');

      await runtimePool.query(`
        SELECT consumer_group, topic, partition_id,
               message_offset, reason, quarantined_at
        FROM quarantined_events LIMIT 0
      `);

      const startup = await runtimePool.query(`
        SELECT has_table_privilege(
          current_user, 'quarantined_events', 'INSERT'
        ) AS can_insert
      `);

      assert.equal(startup.rows[0].can_insert, true);

      await runtimePool.query(`
        SELECT matches
        FROM verify_inbox_payload(NULL::text, NULL::jsonb)
      `);

      await runtimePool.query(`
        SELECT matches
        FROM verify_quarantine_payload(
          NULL::text, NULL::text, NULL::integer,
          NULL::bigint, NULL::text, NULL::bytea
        )
      `);

      const forbidden = [
        ['read-inbox-payload', 'SELECT payload FROM processed_events'],
        ['read-quarantine-payload', 'SELECT payload FROM quarantined_events'],
        ['assume-verifier-identity', `SET ROLE "${verifierRole}"`],
        ['read-orders', 'SELECT * FROM orders'],
        ['modify-order', 'UPDATE orders SET total_cents = 1'],
        ['delete-order', 'DELETE FROM orders'],
        ['truncate-orders', 'TRUNCATE TABLE orders'],
        ['alter-orders', 'ALTER TABLE orders ADD COLUMN forbidden TEXT'],
        ['drop-orders', 'DROP TABLE orders'],
        ['modify-inbox', "UPDATE processed_events SET payload = '{}'::jsonb"],
        ['delete-inbox', 'DELETE FROM processed_events'],
        ['modify-quarantine', 'UPDATE quarantined_events SET payload = NULL'],
        ['delete-quarantine', 'DELETE FROM quarantined_events'],
        ['truncate-quarantine', 'TRUNCATE TABLE quarantined_events'],
        ['create-table', 'CREATE TABLE public.forbidden (id INTEGER)'],
        ['create-schema', 'CREATE SCHEMA forbidden'],
        ['create-temporary-table', 'CREATE TEMP TABLE forbidden (id INTEGER)'],
        ['create-role', `CREATE ROLE "forbidden_${id}"`],
        ['privilege-escalation', 'SET ROLE retail_app'],
      ] as const;

      for (const [operation, sql] of forbidden) {
        const client = await runtimePool.connect();

        try {
          await client.query('BEGIN');

          await assert.rejects(
            () => client.query(sql),
            (error) => hasCode(error, '42501'),
            operation,
          );

          console.log(
            JSON.stringify({
              scenario: 'LP-007-NEGATIVE',
              operation,
              sqlstate: '42501',
              status: 'PASS',
            }),
          );
        } finally {
          try {
            await client.query('ROLLBACK');
          } finally {
            client.release();
          }
        }
      }

      assert.deepEqual(await snapshot(), before);

      console.log(
        JSON.stringify({
          scenario: 'LP-007',
          incorrectDatabaseTargetRejected: true,
          authorizedOperationsVerified: true,
          forbiddenOperationsDenied: forbidden.length,
          additionalOrdersAfterReplay: 0,
          originalOrderValueCents: 24990,
          businessStatePreserved: true,
          status: 'PASS',
        }),
      );
    } catch (error) {
      failures.push(error);
    } finally {
      async function cleanup(operation: () => Promise<unknown>) {
        try {
          await operation();
        } catch (error) {
          failures.push(error);
        }
      }

      if (runtime) {
        const pool = runtime;
        await cleanup(() => pool.end());
      }

      if (owner) {
        const pool = owner;
        await cleanup(() => pool.end());
      }

      if (databaseCreated) {
        await cleanup(() => control.query(`DROP DATABASE "${database}"`));
      }

      if (roleCreated) {
        await cleanup(() => control.query(`DROP ROLE "${role}"`));
      }

      await cleanup(async () => {
        assert.deepEqual(await inventory(), {
          database_exists: false,
          role_exists: false,
        });

        console.log('LP-007 RESOURCE CLEANUP: PASS');
      });

      if (verifierCreated) {
        await cleanup(() => control.query(`DROP ROLE "${verifierRole}"`));
      }

      await cleanup(async () => {
        const result = await control.query(
          'SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = $1) AS present',
          [verifierRole],
        );

        assert.equal(result.rows[0].present, false);
        console.log('PAYLOAD VERIFIER CLEANUP: PASS');
      });

      await cleanup(() => control.end());
    }

    if (failures.length > 0) {
      throw new AggregateError(failures, 'Permanent runtime policy validation failed');
    }
  });
});
