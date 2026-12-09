import { readFile } from 'node:fs/promises';
import { describe, expect, it } from 'vitest';

import {
  QuarantineIdentityConflictError,
  type QuarantineRecord,
} from '../../src/application/quarantine-repository.js';

import { PostgresQuarantineRepository } from '../../src/infrastructure/postgres-quarantine-repository.js';

import { withTestDatabase } from '../helpers/test-database.js';

const migration = await Promise.all([
  readFile(new URL('../../migrations/002_event_quarantine.sql', import.meta.url), 'utf8'),
  readFile(
    new URL('../../migrations/004_quarantine_payload_verification.sql', import.meta.url),
    'utf8',
  ),
]).then((parts) => parts.join('\n'));

function record(overrides: Partial<QuarantineRecord> = {}): QuarantineRecord {
  return {
    consumerGroup: 'synthetic-group',
    topic: 'synthetic-topic',
    partition: 0,
    offset: '9007199254740993',
    reason: 'invalid_payload',
    payload: Buffer.from([255, 0, 123, 125]),
    ...overrides,
  };
}

describe('Persistent event quarantine', () => {
  it('QRT-001: preserves binary payload and exact Kafka offset', async () => {
    await withTestDatabase(async ({ poolA, poolB }) => {
      await poolA.query(migration);

      const repository = new PostgresQuarantineRepository(poolA, 8000);

      const input = record();

      expect(await repository.save(input)).toBe('quarantined');

      const result = await poolB.query(`
        SELECT message_offset::text, reason, payload
        FROM quarantined_events
      `);

      expect(result.rows).toEqual([
        {
          message_offset: input.offset,
          reason: input.reason,
          payload: input.payload,
        },
      ]);

      const counts = await poolB.query(`
        SELECT
          (SELECT COUNT(*) FROM processed_events)::int AS events,
          (SELECT COUNT(*) FROM orders)::int AS orders
      `);

      expect(counts.rows[0]).toEqual({
        events: 0,
        orders: 0,
      });
    });
  });

  it('QRT-002: preserves original state across duplicate deliveries', async () => {
    await withTestDatabase(async ({ poolA, poolB }) => {
      await poolA.query(migration);

      const first = new PostgresQuarantineRepository(poolA, 8000);

      const second = new PostgresQuarantineRepository(poolB, 8000);

      const input = record();

      expect(await first.save(input)).toBe('quarantined');

      const original = await poolB.query('SELECT * FROM quarantined_events');

      expect(await second.save(input)).toBe('duplicate');

      const final = await poolB.query('SELECT * FROM quarantined_events');

      expect(final.rows).toEqual(original.rows);
    });
  });

  it('QRT-003: rejects identity collisions without overwriting evidence', async () => {
    await withTestDatabase(async ({ poolA, poolB }) => {
      await poolA.query(migration);

      const repository = new PostgresQuarantineRepository(poolA, 8000);

      const input = record();

      await repository.save(input);

      const original = await poolB.query('SELECT * FROM quarantined_events');

      await expect(
        repository.save({
          ...input,
          payload: Buffer.from('different'),
        }),
      ).rejects.toBeInstanceOf(QuarantineIdentityConflictError);

      await expect(
        repository.save({
          ...input,
          reason: 'event_identity_conflict',
        }),
      ).rejects.toBeInstanceOf(QuarantineIdentityConflictError);

      const final = await poolB.query('SELECT * FROM quarantined_events');

      expect(final.rows).toEqual(original.rows);
    });
  });

  it('QRT-004: deduplicates concurrent quarantine writes', async () => {
    await withTestDatabase(async ({ poolA, poolB }) => {
      await poolA.query(migration);

      const repositories = [
        new PostgresQuarantineRepository(poolA, 8000),
        new PostgresQuarantineRepository(poolB, 8000),
      ];

      const input = record();

      const results = await Promise.all(
        Array.from({ length: 12 }, (_, index) => repositories[index % 2]!.save(input)),
      );

      expect(results.filter((value) => value === 'quarantined')).toHaveLength(1);

      expect(results.filter((value) => value === 'duplicate')).toHaveLength(11);

      const count = await poolB.query(`
        SELECT COUNT(*)::int AS total
        FROM quarantined_events
      `);

      expect(count.rows[0]).toEqual({ total: 1 });
    });
  });

  it('QRT-005: distinguishes null payload from empty binary payload', async () => {
    await withTestDatabase(async ({ poolA, poolB }) => {
      await poolA.query(migration);

      const repository = new PostgresQuarantineRepository(poolA, 8000);

      const input = record({ payload: null });

      expect(await repository.save(input)).toBe('quarantined');

      expect(await repository.save(input)).toBe('duplicate');

      await expect(
        repository.save({
          ...input,
          payload: Buffer.alloc(0),
        }),
      ).rejects.toBeInstanceOf(QuarantineIdentityConflictError);

      const result = await poolB.query('SELECT payload FROM quarantined_events');

      expect(result.rows).toEqual([{ payload: null }]);
    });
  });

  it('QRT-006: fails closed on oversized payloads and invalid offsets', async () => {
    await withTestDatabase(async ({ poolA, poolB }) => {
      await poolA.query(migration);

      const repository = new PostgresQuarantineRepository(poolA, 8000);

      await expect(repository.save(record({ payload: Buffer.alloc(1048577) }))).rejects.toThrow(
        'Invalid quarantine payload',
      );

      for (const offset of ['-1', '1.5', '9223372036854775808']) {
        await expect(repository.save(record({ offset }))).rejects.toThrow(
          'Invalid quarantine offset',
        );
      }

      const result = await poolB.query(`
        SELECT COUNT(*)::int AS total
        FROM quarantined_events
      `);

      expect(result.rows[0]).toEqual({ total: 0 });
    });
  });
});
