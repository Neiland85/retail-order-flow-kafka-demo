import { describe, expect, it } from 'vitest';
import { OrderProcessor } from '../../src/application/order-processor.js';

import type { OrderCreated } from '../../src/domain/order-event.js';
import { EventIdentityConflictError } from '../../src/application/order-repository.js';
import { PostgresOrderRepository } from '../../src/infrastructure/postgres-order-repository.js';
import { withTestDatabase } from '../helpers/test-database.js';

const event: OrderCreated = {
  eventId: 'evt-integration-001',
  eventType: 'OrderCreated',
  occurredAt: '2026-12-08T12:00:00.000Z',
  data: {
    orderId: 'ord-integration-001',
    customerId: 'synthetic-customer',
    currency: 'EUR',
    items: [
      {
        productId: 'sku-001',
        quantity: 2,
        unitPriceCents: 1250,
      },
    ],
    totalCents: 2500,
  },
};

describe('INC-001: PostgreSQL transactional inbox', () => {
  it('INT-001: persists the event and business order', async () => {
    await withTestDatabase(async ({ poolA }) => {
      const repository = new PostgresOrderRepository(poolA);

      expect(await repository.save(event)).toBe('processed');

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
    });
  });

  it('INT-002: deduplicates across independent pools', async () => {
    await withTestDatabase(async ({ poolA, poolB }) => {
      const first = new PostgresOrderRepository(poolA);
      const second = new PostgresOrderRepository(poolB);

      expect(await first.save(event)).toBe('processed');
      expect(await second.save(event)).toBe('duplicate');

      const result = await poolB.query(`
        SELECT
          (SELECT COUNT(*) FROM processed_events)::int AS events,
          (SELECT COUNT(*) FROM orders)::int AS orders
      `);

      expect(result.rows[0]).toEqual({
        events: 1,
        orders: 1,
      });
    });
  });

  it('INT-003: rejects conflicting event identities', async () => {
    await withTestDatabase(async ({ poolA, poolB }) => {
      const first = new PostgresOrderRepository(poolA);
      const second = new PostgresOrderRepository(poolB);

      await first.save(event);

      const conflicting: OrderCreated = {
        ...event,
        data: {
          ...event.data,
          customerId: 'different-customer',
        },
      };

      await expect(second.save(conflicting)).rejects.toBeInstanceOf(EventIdentityConflictError);

      const result = await poolA.query('SELECT payload FROM processed_events');

      expect(result.rows).toEqual([{ payload: event }]);
    });
  });

  it('INT-004: recognizes equivalent JSON field ordering', async () => {
    await withTestDatabase(async ({ poolA, poolB }) => {
      const first = new PostgresOrderRepository(poolA);
      const second = new PostgresOrderRepository(poolB);

      await first.save(event);

      const reordered: OrderCreated = {
        data: event.data,
        occurredAt: event.occurredAt,
        eventType: event.eventType,
        eventId: event.eventId,
      };

      expect(await second.save(reordered)).toBe('duplicate');
    });
  });

  it('INT-005: rolls back both writes and allows retry', async () => {
    await withTestDatabase(async ({ poolA, poolB }) => {
      const repository = new PostgresOrderRepository(poolA);

      await poolA.query(`
        CREATE FUNCTION fail_order_write()
        RETURNS trigger
        LANGUAGE plpgsql
        AS $$
        BEGIN
          RAISE EXCEPTION 'injected order write failure';
        END;
        $$;

        CREATE TRIGGER injected_failure
        BEFORE INSERT ON orders
        FOR EACH ROW
        EXECUTE FUNCTION fail_order_write();
      `);

      await expect(repository.save(event)).rejects.toThrow('injected order write failure');

      const failed = await poolB.query(`
        SELECT
          (SELECT COUNT(*) FROM processed_events)::int AS events,
          (SELECT COUNT(*) FROM orders)::int AS orders
      `);

      expect(failed.rows[0]).toEqual({
        events: 0,
        orders: 0,
      });

      await poolA.query('DROP TRIGGER injected_failure ON orders');

      expect(await repository.save(event)).toBe('processed');

      const recovered = await poolB.query(`
        SELECT
          (SELECT COUNT(*) FROM processed_events)::int AS events,
          (SELECT COUNT(*) FROM orders)::int AS orders
      `);

      expect(recovered.rows[0]).toEqual({
        events: 1,
        orders: 1,
      });
    });
  });

  it('INT-006: handles concurrent deliveries without duplication', async () => {
    await withTestDatabase(async ({ poolA, poolB }) => {
      const first = new PostgresOrderRepository(poolA);
      const second = new PostgresOrderRepository(poolB);

      const results = await Promise.allSettled(
        Array.from({ length: 20 }, (_, index) => (index % 2 === 0 ? first : second).save(event)),
      );

      expect(
        results.filter((result) => result.status === 'fulfilled' && result.value === 'processed'),
      ).toHaveLength(1);

      expect(
        results.filter((result) => result.status === 'fulfilled' && result.value === 'duplicate'),
      ).toHaveLength(19);

      const persisted = await poolA.query(`
        SELECT
          (SELECT COUNT(*) FROM processed_events)::int AS events,
          (SELECT COUNT(*) FROM orders)::int AS orders
      `);

      expect(persisted.rows[0]).toEqual({
        events: 1,
        orders: 1,
      });
    });
  });
});

describe('INC-001: application regression', () => {
  it('INT-007: preserves idempotency across independent processors', async () => {
    await withTestDatabase(async ({ poolA, poolB }) => {
      const firstProcessor = new OrderProcessor(new PostgresOrderRepository(poolA));

      const restartedProcessor = new OrderProcessor(new PostgresOrderRepository(poolB));

      expect((await firstProcessor.process(event)).status).toBe('processed');

      expect(await restartedProcessor.process(event)).toEqual({
        status: 'duplicate',
        eventId: event.eventId,
      });

      const persisted = await poolB.query(`
        SELECT
          (SELECT COUNT(*) FROM processed_events)::int AS events,
          (SELECT COUNT(*) FROM orders)::int AS orders
      `);

      expect(persisted.rows[0]).toEqual({
        events: 1,
        orders: 1,
      });

      expect(restartedProcessor.metrics.processed).toBe(0);
      expect(restartedProcessor.metrics.duplicates).toBe(1);
    });
  });
});
