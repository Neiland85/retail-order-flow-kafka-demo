import { createTcpFaultProxy } from '../helpers/tcp-fault-proxy.js';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { spawn } from 'node:child_process';
import { readFile } from 'node:fs/promises';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';

import KafkaJS from 'kafkajs';
import pg from 'pg';
import { describe, it } from 'vitest';

import { createTestTopicLease } from '../helpers/test-topic-lease.js';

type LogEntry = Record<string, unknown>;

type ExitState = {
  code: number | null;
  signal: NodeJS.Signals | null;
};

async function waitFor(
  probe: () => boolean | Promise<boolean>,
  description: string,
  timeout = 20000,
): Promise<void> {
  const started = performance.now();

  while (performance.now() - started < timeout) {
    if (await probe()) return;
    await delay(50);
  }

  throw new Error(description);
}

function launch(databaseUrl: string, topic: string, groupId: string) {
  const child = spawn(process.execPath, ['dist/src/consumer.js'], {
    env: {
      ...process.env,
      DATABASE_URL: databaseUrl,
      KAFKA_BROKERS: '127.0.0.1:9092',
      KAFKA_TOPIC: topic,
      KAFKA_GROUP_ID: groupId,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });

  const state = {
    child,
    logs: [] as LogEntry[],
    closed: undefined as ExitState | undefined,
    spawnError: undefined as Error | undefined,
  };

  child.on('error', (error) => {
    state.spawnError = error;
  });

  child.on('close', (code, signal) => {
    state.closed = { code, signal };
  });

  for (const stream of [child.stdout, child.stderr]) {
    createInterface({ input: stream }).on('line', (line) => {
      try {
        const entry = JSON.parse(line) as LogEntry;

        if (entry && typeof entry === 'object') {
          state.logs.push(entry);
        }
      } catch {
        // Non-JSON diagnostics are not evidence.
      }
    });
  }

  return state;
}

type Runtime = ReturnType<typeof launch>;

async function waitLog(
  run: Runtime,
  predicate: (entry: LogEntry) => boolean,
  description: string,
): Promise<void> {
  await waitFor(() => {
    if (run.spawnError) throw run.spawnError;

    if (run.logs.some(predicate)) return true;

    if (run.closed) {
      throw new Error(`Consumer exited before ${description}`);
    }

    return false;
  }, description);
}

async function stop(run: Runtime): Promise<void> {
  if (run.closed) return;

  run.child.kill('SIGTERM');

  try {
    await waitFor(() => Boolean(run.closed), 'Graceful consumer shutdown timeout', 10000);
  } catch (error) {
    run.child.kill('SIGKILL');

    await waitFor(() => Boolean(run.closed), 'Forced consumer shutdown timeout', 5000);

    throw error;
  }
}

function report(scenario: string, data: Record<string, unknown>): void {
  console.log(
    JSON.stringify({
      scenario,
      ...data,
      status: 'PASS',
    }),
  );
}

function verifyDeliveryTelemetry(
  run: Runtime,
  scenario: string,
  expected: Record<string, number>,
): void {
  const reports = run.logs.filter((entry) => entry.message === 'consumer_shutdown_completed');

  assert.equal(reports.length, 1);

  const observed = reports[0]?.deliveryMetrics;

  assert.ok(observed && typeof observed === 'object' && !Array.isArray(observed));

  const metrics = observed as Record<string, unknown>;

  const defaults = {
    received: 0,
    completed: 0,
    inFlight: 0,
    processed: 0,
    duplicate: 0,
    quarantined: 0,
    quarantineDuplicate: 0,
    persistenceUnconfirmed: 0,
    ackNotAttempted: 0,
    ackUnconfirmed: 0,
    ackConfirmed: 0,
    ackNotAttemptedAfterPersistence: 0,
    failures: 0,
    deadlineFailures: 0,
    retriesPlanned: 0,
  };

  const counters = {
    ...defaults,
    ...expected,
  };

  for (const [key, value] of Object.entries(counters)) {
    assert.equal(metrics[key], value, scenario + ': ' + key);
  }

  assert.equal(counters.received, counters.completed + counters.inFlight);

  assert.equal(
    counters.completed,
    counters.processed +
      counters.duplicate +
      counters.quarantined +
      counters.quarantineDuplicate +
      counters.persistenceUnconfirmed,
  );

  assert.equal(
    counters.completed,
    counters.ackNotAttempted + counters.ackUnconfirmed + counters.ackConfirmed,
  );

  const total = metrics.durationMsTotal;
  const max = metrics.durationMsMax;

  assert.ok(typeof total === 'number' && Number.isFinite(total));

  assert.ok(typeof max === 'number' && Number.isFinite(max));

  assert.ok(total >= max);
  assert.ok(max >= 0);

  console.log(
    JSON.stringify({
      scenario,
      deliveryMetrics: metrics,
      invariantsPreserved: true,
      status: 'PASS',
    }),
  );
}

describe('Durable runtime quarantine', () => {
  it('QDL-001 through QDL-006: preserves rejected messages before acknowledging and recovers safely', async () => {
    const base = new URL(process.env.TEST_DATABASE_URL ?? '');

    assert.equal(base.pathname, '/retail_orders_test');

    assert.ok(['localhost', '127.0.0.1'].includes(base.hostname));

    assert.equal(base.port, '55432');

    const id = randomUUID();

    const database = `qdl_${id.replaceAll('-', '')}`;

    const topic = `res-009-${id}`;
    const groupId = `res-009-group-${id}`;

    assert.match(database, /^qdl_[a-f0-9]{32}$/);

    const isolatedUrl = new URL(base);

    isolatedUrl.pathname = `/${database}`;

    const control = new pg.Pool({
      connectionString: base.toString(),
      max: 1,
      connectionTimeoutMillis: 2000,
      statement_timeout: 10000,
    });

    const kafka = new KafkaJS.Kafka({
      clientId: `quarantine-validation-${id}`,
      brokers: ['127.0.0.1:9092'],
      connectionTimeout: 2000,
      requestTimeout: 5000,
      retry: { retries: 0 },
    });

    const admin = kafka.admin();
    const producer = kafka.producer();

    const lease = createTestTopicLease(admin, topic);

    const failures: unknown[] = [];

    let db: pg.Pool | undefined;
    let running: Runtime | undefined;
    let databaseCreated = false;
    let baselineVerified = false;

    async function cleanup(name: string, operation: () => Promise<void>): Promise<void> {
      try {
        await operation();
        console.log(`${name}: PASS`);
      } catch (error) {
        failures.push(error);
        console.error(`${name}: FAIL`);
      }
    }

    async function groupExists(): Promise<boolean> {
      return (await admin.listGroups()).groups.some((group) => group.groupId === groupId);
    }

    async function offset(): Promise<string> {
      const result = await admin.fetchOffsets({
        groupId,
        topics: [topic],
      });

      assert.equal(result.length, 1);
      assert.equal(result[0]?.topic, topic);
      assert.equal(result[0]?.partitions.length, 1);

      const value = result[0]?.partitions[0];

      assert.ok(value);
      assert.equal(value.partition, 0);

      return value.offset;
    }

    async function publish(payload: Buffer): Promise<void> {
      await producer.send({
        topic,
        messages: [
          {
            partition: 0,
            value: payload,
          },
        ],
      });
    }

    async function acknowledged(run: Runtime, expectedOffset: string): Promise<void> {
      await waitLog(
        run,
        (entry) => entry.message === 'offset_committed' && entry.offset === expectedOffset,
        `Offset ${expectedOffset} acknowledgement`,
      );

      assert.equal(await offset(), expectedOffset);
    }

    async function snapshot(pool: pg.Pool) {
      return {
        events: (
          await pool.query(`
          SELECT *
          FROM processed_events
          ORDER BY event_id
        `)
        ).rows,

        orders: (
          await pool.query(`
          SELECT *
          FROM orders
          ORDER BY order_id
        `)
        ).rows,

        quarantine: (
          await pool.query(`
          SELECT *
          FROM quarantined_events
          ORDER BY message_offset
        `)
        ).rows,
      };
    }

    function start(): Runtime {
      running = launch(isolatedUrl.toString(), topic, groupId);

      return running;
    }

    const validEvent = {
      eventId: `evt-${id}`,
      eventType: 'OrderCreated',
      occurredAt: '2026-12-08T12:00:00.000Z',
      data: {
        orderId: `ord-${id}`,
        customerId: 'synthetic',
        currency: 'EUR',
        items: [
          {
            productId: 'synthetic-product',
            quantity: 1,
            unitPriceCents: 1000,
          },
        ],
        totalCents: 1000,
      },
    };

    const malformed = Buffer.from([255, 0, 123]);

    const conflicting = Buffer.from(
      JSON.stringify({
        ...validEvent,
        data: {
          ...validEvent.data,
          customerId: 'different-synthetic-customer',
        },
      }),
    );

    const blockedPayload = Buffer.from('{synthetic-invalid');

    try {
      assert.equal(
        (await control.query('SELECT current_database() AS name')).rows[0]?.name,
        'retail_orders_test',
      );

      await admin.connect();

      assert.ok(!(await admin.listTopics()).includes(topic));

      assert.equal(await groupExists(), false);

      assert.equal(
        (await control.query('SELECT datname FROM pg_database WHERE datname = $1', [database]))
          .rowCount,
        0,
      );

      baselineVerified = true;

      await control.query(`CREATE DATABASE "${database}"`);

      databaseCreated = true;

      db = new pg.Pool({
        connectionString: isolatedUrl.toString(),
        max: 2,
        connectionTimeoutMillis: 2000,
        statement_timeout: 10000,
      });

      const observer = db;

      assert.equal(
        (await observer.query('SELECT current_database() AS name')).rows[0]?.name,
        database,
      );

      await observer.query(
        await Promise.all([
          readFile(
            new URL('../../migrations/001_transactional_inbox.sql', import.meta.url),
            'utf8',
          ),
          readFile(
            new URL('../../migrations/003_inbox_payload_verification.sql', import.meta.url),
            'utf8',
          ),
        ]).then((parts) => parts.join('\n')),
      );

      await lease.provision();

      // QDL-001: startup without quarantine migration.

      const missing = start();

      await waitFor(() => Boolean(missing.closed), 'Consumer failed to reject missing migration');

      assert.deepEqual(missing.closed, {
        code: 1,
        signal: null,
      });

      assert.ok(!missing.logs.some((entry) => entry.message === 'consumer_ready'));

      assert.equal(await groupExists(), false);

      verifyDeliveryTelemetry(missing, 'OBS-RUNTIME-001', {});

      report('QDL-001', {
        migrationPresent: false,
        consumerReady: false,
        consumerGroupCreated: false,
        exitCode: 1,
      });

      await observer.query(
        await Promise.all([
          readFile(new URL('../../migrations/002_event_quarantine.sql', import.meta.url), 'utf8'),
          readFile(
            new URL('../../migrations/004_quarantine_payload_verification.sql', import.meta.url),
            'utf8',
          ),
        ]).then((parts) => parts.join('\n')),
      );

      await producer.connect();

      const active = start();

      await waitLog(
        active,
        (entry) => entry.message === 'consumer_ready' && entry.quarantine === 'postgresql',
        'Quarantine-enabled consumer readiness',
      );

      // QDL-002: malformed binary message.

      await publish(malformed);
      await acknowledged(active, '1');

      const first = await snapshot(observer);

      assert.equal(first.events.length, 0);
      assert.equal(first.orders.length, 0);
      assert.equal(first.quarantine.length, 1);

      assert.equal(first.quarantine[0]?.reason, 'invalid_payload');

      assert.equal(first.quarantine[0]?.message_offset, '0');

      assert.equal(first.quarantine[0]?.consumer_group, groupId);

      assert.equal(first.quarantine[0]?.topic, topic);
      assert.equal(first.quarantine[0]?.partition_id, 0);

      assert.deepEqual(first.quarantine[0]?.payload, malformed);

      report('QDL-002', {
        committedOffset: '1',
        persistedQuarantine: 1,
        persistedOrders: 0,
        binaryPayloadPreserved: true,
      });

      // QDL-003: valid order after rejected message.

      await publish(Buffer.from(JSON.stringify(validEvent)));

      await acknowledged(active, '2');

      const second = await snapshot(observer);

      assert.equal(second.events.length, 1);
      assert.equal(second.orders.length, 1);

      assert.deepEqual(second.events[0]?.payload, validEvent);

      assert.equal(second.orders[0]?.order_id, validEvent.data.orderId);

      assert.equal(second.orders[0]?.source_event_id, validEvent.eventId);

      assert.equal(String(second.orders[0]?.total_cents), '1000');

      assert.deepEqual(second.quarantine, first.quarantine);

      report('QDL-003', {
        committedOffset: '2',
        persistedOrders: 1,
        persistedQuarantine: 1,
        partitionProgressPreserved: true,
      });

      // QDL-004: conflicting event identity.

      await publish(conflicting);
      await acknowledged(active, '3');

      const third = await snapshot(observer);

      assert.deepEqual(third.events, second.events);
      assert.deepEqual(third.orders, second.orders);
      assert.equal(third.quarantine.length, 2);

      assert.deepEqual(third.quarantine[0], first.quarantine[0]);

      assert.equal(third.quarantine[1]?.reason, 'event_identity_conflict');

      assert.equal(third.quarantine[1]?.message_offset, '2');

      assert.deepEqual(third.quarantine[1]?.payload, conflicting);

      report('QDL-004', {
        committedOffset: '3',
        persistedOrders: 1,
        persistedQuarantine: 2,
        originalOrderPreserved: true,
      });

      // QDL-005: quarantine write failure.

      await observer.query(`
        CREATE SEQUENCE quarantine_failure_attempts;

        CREATE FUNCTION reject_quarantine_write()
        RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          PERFORM nextval(
            'quarantine_failure_attempts'
          );

          RAISE EXCEPTION
            'Synthetic quarantine persistence failure'
            USING ERRCODE = '23514';
        END;
        $$;

        CREATE TRIGGER quarantine_failure
          BEFORE INSERT ON quarantined_events
          FOR EACH ROW
          EXECUTE FUNCTION reject_quarantine_write();
      `);

      await publish(blockedPayload);

      await waitFor(
        () => Boolean(active.closed),
        'Consumer did not terminate after quarantine failure',
      );

      assert.deepEqual(active.closed, {
        code: 1,
        signal: null,
      });

      const attempts = await observer.query(`
        SELECT last_value::int AS attempts, is_called
        FROM quarantine_failure_attempts
      `);

      assert.deepEqual(attempts.rows[0], {
        attempts: 1,
        is_called: true,
      });

      assert.equal(await offset(), '3');

      assert.deepEqual(await snapshot(observer), third);

      assert.ok(
        active.logs.some((entry) => entry.message === 'consumer_crash' && entry.restart === false),
      );

      verifyDeliveryTelemetry(active, 'OBS-RUNTIME-002', {
        received: 4,
        completed: 4,
        processed: 1,
        quarantined: 2,
        persistenceUnconfirmed: 1,
        ackNotAttempted: 1,
        ackConfirmed: 3,
        failures: 1,
      });

      report('QDL-005', {
        committedOffset: '3',
        quarantineAttempts: 1,
        persistedQuarantine: 2,
        originalStatePreserved: true,
        exitCode: 1,
      });

      // QDL-006: controlled recovery.

      await observer.query(`
        DROP TRIGGER quarantine_failure
          ON quarantined_events;

        DROP FUNCTION reject_quarantine_write();
      `);

      const recovered = start();

      await acknowledged(recovered, '4');

      const final = await snapshot(observer);

      assert.deepEqual(final.events, third.events);
      assert.deepEqual(final.orders, third.orders);
      assert.equal(final.quarantine.length, 3);

      assert.deepEqual(final.quarantine.slice(0, 2), third.quarantine);

      assert.equal(final.quarantine[2]?.message_offset, '3');

      assert.equal(final.quarantine[2]?.reason, 'invalid_payload');

      assert.deepEqual(final.quarantine[2]?.payload, blockedPayload);

      await stop(recovered);

      assert.deepEqual(recovered.closed, {
        code: 0,
        signal: null,
      });

      verifyDeliveryTelemetry(recovered, 'OBS-RUNTIME-003', {
        received: 1,
        completed: 1,
        quarantined: 1,
        ackConfirmed: 1,
      });

      report('QDL-006-RECOVERY', {
        committedOffset: '4',
        persistedQuarantine: 3,
        persistedOrders: 1,
        sameConsumerGroup: true,
      });

      // Controlled rewind of the experimental group.

      await admin.setOffsets({
        groupId,
        topic,
        partitions: [
          {
            partition: 0,
            offset: '3',
          },
        ],
      });

      assert.equal(await offset(), '3');

      const replay = start();

      await acknowledged(replay, '4');

      assert.ok(
        replay.logs.some(
          (entry) =>
            entry.message === 'event_quarantined' &&
            entry.offset === '3' &&
            entry.outcome === 'duplicate',
        ),
      );

      assert.deepEqual(await snapshot(observer), final);

      await stop(replay);

      assert.deepEqual(replay.closed, {
        code: 0,
        signal: null,
      });

      verifyDeliveryTelemetry(replay, 'OBS-RUNTIME-004', {
        received: 1,
        completed: 1,
        quarantineDuplicate: 1,
        ackConfirmed: 1,
      });

      report('QDL-006-REPLAY', {
        committedOffset: '4',
        quarantineOutcome: 'duplicate',
        persistedQuarantine: 3,
        persistedOrders: 1,
        originalSnapshotPreserved: true,
        exitCode: 0,
      });
    } catch (error) {
      failures.push(error);
    } finally {
      if (running) {
        const current = running;

        await cleanup('Consumer termination', () => stop(current));
      }

      await cleanup('Producer disconnect', () => producer.disconnect());

      if (lease.owned) {
        await cleanup('Owned consumer group removal', async () => {
          if (await groupExists()) {
            await admin.deleteGroups([groupId]);
          }
        });
      }

      await cleanup('Owned topic removal', () => lease.cleanup());

      if (baselineVerified) {
        await cleanup('Independent Kafka resource verification', async () => {
          await waitFor(
            async () => !(await admin.listTopics()).includes(topic) && !(await groupExists()),
            'Experimental Kafka resources remain',
            10000,
          );
        });
      }

      await cleanup('Admin disconnect', () => admin.disconnect());

      if (db) {
        const observer = db;

        await cleanup('Experimental database pool closure', () => observer.end());
      }

      if (databaseCreated) {
        await cleanup('Experimental database removal', async () => {
          await control.query(`DROP DATABASE "${database}"`);

          assert.equal(
            (await control.query('SELECT datname FROM pg_database WHERE datname = $1', [database]))
              .rowCount,
            0,
          );
        });
      }

      await cleanup('Control pool closure', () => control.end());
    }

    if (failures.length > 0) {
      throw new AggregateError(failures, `Runtime quarantine validation failed: ${id}`);
    }

    report('QDL-FINAL', {
      experimentalResourcesRemaining: 0,
      runtimeQuarantineValidated: true,
    });
  });
});

describe('Permanent runtime recovery', () => {
  it('RUN-001 through RUN-005: bounds recovery and preserves ambiguous commits', async () => {
    const base = new URL(process.env.TEST_DATABASE_URL ?? '');

    assert.equal(base.pathname, '/retail_orders_test');
    assert.ok(['localhost', '127.0.0.1'].includes(base.hostname));
    assert.equal(base.port, '55432');

    const id = randomUUID();
    const database = `rec_${id.replaceAll('-', '')}`;
    const topic = `res-009-${id}`;
    const groupId = `res-009-group-${id}`;

    assert.match(database, /^rec_[a-f0-9]{32}$/);

    const isolatedUrl = new URL(base);
    isolatedUrl.pathname = `/${database}`;

    const control = new pg.Pool({
      connectionString: base.toString(),
      max: 1,
      connectionTimeoutMillis: 2000,
      statement_timeout: 10000,
    });

    const kafka = new KafkaJS.Kafka({
      clientId: `permanent-recovery-${id}`,
      brokers: ['127.0.0.1:9092'],
      connectionTimeout: 2000,
      requestTimeout: 5000,
      retry: { retries: 0 },
    });

    const admin = kafka.admin();
    const producer = kafka.producer();
    const lease = createTestTopicLease(admin, topic);

    const failures: unknown[] = [];

    let db: pg.Pool | undefined;
    let running: Runtime | undefined;
    let databaseCreated = false;
    let baselineVerified = false;

    let proxy: Awaited<ReturnType<typeof createTcpFaultProxy>> | undefined;

    let blocker: pg.PoolClient | undefined;

    async function cleanup(name: string, operation: () => Promise<void>): Promise<void> {
      try {
        await operation();
        console.log(`${name}: PASS`);
      } catch (error) {
        failures.push(error);
        console.error(`${name}: FAIL`);
      }
    }

    async function groupExists(): Promise<boolean> {
      return (await admin.listGroups()).groups.some((group) => group.groupId === groupId);
    }

    async function offset(): Promise<string> {
      const result = await admin.fetchOffsets({
        groupId,
        topics: [topic],
      });

      assert.equal(result.length, 1);
      assert.equal(result[0]?.topic, topic);
      assert.equal(result[0]?.partitions.length, 1);

      const partition = result[0]?.partitions[0];

      assert.ok(partition);
      assert.equal(partition.partition, 0);

      return partition.offset;
    }

    function start(connectionString = isolatedUrl.toString()): Runtime {
      running = launch(connectionString, topic, groupId);
      return running;
    }

    async function ready(run: Runtime): Promise<void> {
      await waitLog(
        run,
        (entry) => entry.message === 'consumer_ready' && entry.quarantine === 'postgresql',
        'Consumer readiness',
      );
    }

    async function acknowledged(run: Runtime, expected: string): Promise<void> {
      await waitLog(
        run,
        (entry) => entry.message === 'offset_committed' && entry.offset === expected,
        `Offset ${expected} acknowledgement`,
      );

      assert.equal(await offset(), expected);
    }

    function event(suffix: string) {
      return {
        eventId: `evt-${id}-${suffix}`,
        eventType: 'OrderCreated',
        occurredAt: '2026-12-08T12:00:00.000Z',
        data: {
          orderId: `ord-${id}-${suffix}`,
          customerId: 'synthetic',
          currency: 'EUR',
          items: [
            {
              productId: 'synthetic-product',
              quantity: 1,
              unitPriceCents: 1000,
            },
          ],
          totalCents: 1000,
        },
      };
    }

    async function publish(value: ReturnType<typeof event>): Promise<void> {
      await producer.send({
        topic,
        messages: [
          {
            partition: 0,
            key: value.data.orderId,
            value: JSON.stringify(value),
          },
        ],
      });
    }

    async function snapshot(pool: pg.Pool) {
      return {
        events: (
          await pool.query(`
          SELECT * FROM processed_events
          ORDER BY event_id
        `)
        ).rows,

        orders: (
          await pool.query(`
          SELECT * FROM orders
          ORDER BY order_id
        `)
        ).rows,

        quarantine: (
          await pool.query(`
          SELECT * FROM quarantined_events
          ORDER BY message_offset
        `)
        ).rows,
      };
    }

    async function attempts(pool: pg.Pool): Promise<number> {
      const result = await pool.query(`
        SELECT last_value::int AS attempts, is_called
        FROM recovery_attempts
      `);

      assert.equal(result.rows[0]?.is_called, true);

      return result.rows[0]?.attempts;
    }

    const first = event('temporary');
    const second = event('persistent');
    const ambiguous = event('ambiguous');

    try {
      assert.equal(
        (await control.query('SELECT current_database() AS name')).rows[0]?.name,
        'retail_orders_test',
      );

      await admin.connect();

      assert.ok(!(await admin.listTopics()).includes(topic));
      assert.equal(await groupExists(), false);

      assert.equal(
        (await control.query('SELECT datname FROM pg_database WHERE datname = $1', [database]))
          .rowCount,
        0,
      );

      baselineVerified = true;

      await control.query(`CREATE DATABASE "${database}"`);
      databaseCreated = true;

      db = new pg.Pool({
        connectionString: isolatedUrl.toString(),
        max: 4,
        connectionTimeoutMillis: 2000,
        statement_timeout: 10000,
      });

      const observer = db;

      assert.equal(
        (await observer.query('SELECT current_database() AS name')).rows[0]?.name,
        database,
      );

      for (const migration of [
        '001_transactional_inbox.sql',
        '002_event_quarantine.sql',
        '003_inbox_payload_verification.sql',
        '004_quarantine_payload_verification.sql',
      ]) {
        await observer.query(
          await readFile(new URL(`../../migrations/${migration}`, import.meta.url), 'utf8'),
        );
      }

      await observer.query(`
        CREATE SEQUENCE recovery_attempts START 1;

        CREATE FUNCTION simulate_storage_failure()
        RETURNS trigger LANGUAGE plpgsql AS $$
        DECLARE
          attempt bigint;
        BEGIN
          attempt := nextval('recovery_attempts');

          IF attempt <= 2
             OR NEW.order_id = '${second.data.orderId}'
          THEN
            RAISE EXCEPTION 'Synthetic serialization failure'
              USING ERRCODE = '40001';
          END IF;

          RETURN NEW;
        END;
        $$;

        CREATE TRIGGER recovery_failure
          BEFORE INSERT ON orders
          FOR EACH ROW
          EXECUTE FUNCTION simulate_storage_failure();
      `);

      await lease.provision();
      await producer.connect();

      const active = start();

      await ready(active);

      // RUN-001: transient recovery.

      await publish(first);
      await acknowledged(active, '1');

      assert.equal(await attempts(observer), 3);
      assert.equal(active.closed, undefined);

      const initial = await snapshot(observer);

      assert.equal(initial.events.length, 1);
      assert.equal(initial.orders.length, 1);
      assert.equal(initial.quarantine.length, 0);
      assert.deepEqual(initial.events[0]?.payload, first);
      assert.equal(initial.orders[0]?.source_event_id, first.eventId);
      assert.equal(String(initial.orders[0]?.total_cents), '1000');

      report('RUN-001', {
        storageAttempts: 3,
        committedOffset: '1',
        persistedOrders: 1,
      });

      // RUN-002: retry exhaustion.

      await publish(second);

      await waitFor(() => Boolean(active.closed), 'Retry exhaustion exit');

      assert.deepEqual(active.closed, {
        code: 1,
        signal: null,
      });

      assert.equal(await attempts(observer), 6);
      assert.equal(await offset(), '1');
      assert.deepEqual(await snapshot(observer), initial);

      assert.ok(
        active.logs.some((entry) => entry.message === 'consumer_crash' && entry.restart === false),
      );

      verifyDeliveryTelemetry(active, 'OBS-RUNTIME-005', {
        received: 2,
        completed: 2,
        processed: 1,
        persistenceUnconfirmed: 1,
        ackConfirmed: 1,
        ackNotAttempted: 1,
        retriesPlanned: 4,
        failures: 1,
      });

      report('RUN-002', {
        additionalStorageAttempts: 3,
        committedOffset: '1',
        previousSnapshotPreserved: true,
        exitCode: 1,
      });

      // RUN-003: controlled recovery.

      await observer.query(`
        DROP TRIGGER recovery_failure ON orders;
        DROP FUNCTION simulate_storage_failure();
      `);

      const recovered = start();

      await acknowledged(recovered, '2');

      const recoveredState = await snapshot(observer);

      assert.equal(recoveredState.events.length, 2);
      assert.equal(recoveredState.orders.length, 2);
      assert.equal(recoveredState.quarantine.length, 0);

      for (const value of [first, second]) {
        assert.deepEqual(
          recoveredState.events.find((row) => row.event_id === value.eventId)?.payload,
          value,
        );

        const order = recoveredState.orders.find((row) => row.order_id === value.data.orderId);

        assert.equal(order?.source_event_id, value.eventId);
        assert.equal(String(order?.total_cents), '1000');
      }

      assert.deepEqual(
        recoveredState.events.find((row) => row.event_id === first.eventId),
        initial.events[0],
      );

      assert.deepEqual(
        recoveredState.orders.find((row) => row.order_id === first.data.orderId),
        initial.orders[0],
      );

      await stop(recovered);

      assert.deepEqual(recovered.closed, {
        code: 0,
        signal: null,
      });

      verifyDeliveryTelemetry(recovered, 'OBS-RUNTIME-006', {
        received: 1,
        completed: 1,
        processed: 1,
        ackConfirmed: 1,
      });

      report('RUN-003', {
        committedOffset: '2',
        persistedOrders: 2,
        exitCode: 0,
      });

      // RUN-004: ambiguous commit and owned deadline.

      await observer.query(`
        ALTER SEQUENCE recovery_attempts RESTART WITH 1;

        CREATE FUNCTION delay_recovery_write()
        RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          PERFORM nextval('recovery_attempts');
          PERFORM pg_sleep(2.5);
          RETURN NEW;
        END;
        $$;

        CREATE TRIGGER delayed_recovery_write
          BEFORE INSERT ON orders
          FOR EACH ROW
          EXECUTE FUNCTION delay_recovery_write();

        CREATE FUNCTION hold_recovery_commit()
        RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          PERFORM set_config('lock_timeout', '0', true);

          PERFORM pg_advisory_xact_lock(
            hashtextextended(current_database(), 0)
          );

          RETURN NEW;
        END;
        $$;

        CREATE CONSTRAINT TRIGGER recovery_commit_barrier
          AFTER INSERT ON orders
          DEFERRABLE INITIALLY DEFERRED
          FOR EACH ROW
          EXECUTE FUNCTION hold_recovery_commit();
      `);

      proxy = await createTcpFaultProxy('127.0.0.1', 55432);

      const proxiedUrl = new URL(isolatedUrl);

      proxiedUrl.hostname = '127.0.0.1';
      proxiedUrl.port = String(proxy.port);

      blocker = await observer.connect();

      await blocker.query(`
        SELECT pg_advisory_lock(
          hashtextextended(current_database(), 0)
        )
      `);

      const blockerPid = (await blocker.query('SELECT pg_backend_pid() AS pid')).rows[0]?.pid;

      const interrupted = start(proxiedUrl.toString());

      await ready(interrupted);

      const started = performance.now();

      await publish(ambiguous);

      await waitFor(
        async () => {
          if (interrupted.closed) {
            throw new Error('Premature consumer exit');
          }

          const result = await observer.query(
            `
          SELECT pid
          FROM pg_stat_activity
          WHERE datname = current_database()
            AND query = 'COMMIT'
            AND wait_event_type = 'Lock'
            AND $1 = ANY(pg_blocking_pids(pid))
        `,
            [blockerPid],
          );

          return result.rowCount === 1;
        },
        'Commit barrier not reached',
        10000,
      );

      assert.equal(await attempts(observer), 1);

      assert.deepEqual(await snapshot(observer), recoveredState);

      proxy.stall();

      const unlock = await blocker.query(`
        SELECT pg_advisory_unlock(
          hashtextextended(current_database(), 0)
        ) AS released
      `);

      assert.equal(unlock.rows[0]?.released, true);

      blocker.release();
      blocker = undefined;

      await waitFor(
        async () => {
          const state = await snapshot(observer);

          return state.events.length === 3 && state.orders.length === 3;
        },
        'Server commit not independently observed',
        3000,
      );

      const committedState = await snapshot(observer);

      assert.equal(interrupted.closed, undefined);
      assert.equal(await offset(), '2');

      assert.deepEqual(
        committedState.events.find((row) => row.event_id === ambiguous.eventId)?.payload,
        ambiguous,
      );

      const committedOrder = committedState.orders.find(
        (row) => row.order_id === ambiguous.data.orderId,
      );

      assert.equal(committedOrder?.source_event_id, ambiguous.eventId);

      assert.equal(String(committedOrder?.total_cents), '1000');

      assert.deepEqual(
        committedState.events.filter((row) => row.event_id !== ambiguous.eventId),
        recoveredState.events,
      );

      assert.deepEqual(
        committedState.orders.filter((row) => row.order_id !== ambiguous.data.orderId),
        recoveredState.orders,
      );

      assert.deepEqual(committedState.quarantine, []);

      await waitFor(() => Boolean(interrupted.closed), 'Storage deadline exit');

      const publishToExitMs = Math.round(performance.now() - started);

      assert.deepEqual(interrupted.closed, {
        code: 1,
        signal: null,
      });

      assert.ok(
        interrupted.logs.some(
          (entry) =>
            entry.message === 'consumer_crash' &&
            entry.restart === false &&
            Array.isArray(entry.errorTypes) &&
            entry.errorTypes.includes('StorageAttemptDeadlineError'),
        ),
      );

      assert.equal(await offset(), '2');
      assert.equal(await attempts(observer), 1);

      assert.deepEqual(await snapshot(observer), committedState);

      verifyDeliveryTelemetry(interrupted, 'OBS-RUNTIME-007', {
        received: 1,
        completed: 1,
        persistenceUnconfirmed: 1,
        ackNotAttempted: 1,
        deadlineFailures: 1,
        failures: 1,
      });

      report('RUN-004', {
        configuredDeadlineMs: 8000,
        publishToExitMs,
        storageAttempts: 1,
        committedOffset: '2',
        persistedOrders: 3,
        exitCode: 1,
      });

      // RUN-005: idempotent replay after ambiguous commit.

      proxy.restore();

      const replay = start(proxiedUrl.toString());

      await acknowledged(replay, '3');

      assert.ok(
        replay.logs.some(
          (entry) => entry.message === 'order_duplicate' && entry.eventId === ambiguous.eventId,
        ),
      );

      assert.equal(await attempts(observer), 1);

      assert.deepEqual(await snapshot(observer), committedState);

      await stop(replay);

      assert.deepEqual(replay.closed, {
        code: 0,
        signal: null,
      });

      verifyDeliveryTelemetry(replay, 'OBS-RUNTIME-008', {
        received: 1,
        completed: 1,
        duplicate: 1,
        ackConfirmed: 1,
      });

      report('RUN-005', {
        committedOffset: '3',
        persistedOrders: 3,
        additionalOrderWrites: 0,
        originalSnapshotPreserved: true,
        exitCode: 0,
      });
    } catch (error) {
      failures.push(error);
    } finally {
      proxy?.restore();

      if (blocker) {
        const connection = blocker;

        await cleanup('Blocker release', async () => {
          connection.release(true);
        });
      }

      if (running) {
        const current = running;

        await cleanup('Consumer termination', () => stop(current));
      }

      await cleanup('Producer disconnect', () => producer.disconnect());

      if (lease.owned) {
        await cleanup('Owned group removal', async () => {
          if (await groupExists()) {
            await admin.deleteGroups([groupId]);
          }
        });
      }

      await cleanup('Owned topic removal', () => lease.cleanup());

      if (baselineVerified) {
        await cleanup('Independent Kafka resource verification', async () => {
          await waitFor(
            async () => !(await admin.listTopics()).includes(topic) && !(await groupExists()),
            'Experimental Kafka resources remain',
            10000,
          );
        });
      }

      await cleanup('Admin disconnect', () => admin.disconnect());

      if (proxy) {
        const current = proxy;

        await cleanup('Proxy closure', () => current.close());
      }

      if (db) {
        const current = db;

        await cleanup('Database pool closure', () => current.end());
      }

      if (databaseCreated) {
        await cleanup('Experimental database removal', async () => {
          await control.query(`DROP DATABASE "${database}"`);

          assert.equal(
            (await control.query('SELECT datname FROM pg_database WHERE datname = $1', [database]))
              .rowCount,
            0,
          );
        });
      }

      await cleanup('Control pool closure', () => control.end());
    }

    if (failures.length > 0) {
      throw new AggregateError(failures, `Permanent runtime recovery failed: ${id}`);
    }

    report('RUN-FINAL', {
      runtimeScenariosVerified: 5,
      additionalTelemetryCheckpoints: 4,
      experimentalResourcesRemaining: 0,
    });
  });
});
