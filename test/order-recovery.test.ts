import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { OrderProcessor } from '../src/application/order-processor.js';
import { OrderStore } from '../src/infrastructure/order-store.js';

const validOrder = {
  eventId: 'evt-001',
  eventType: 'OrderCreated',
  occurredAt: '2026-10-20T12:00:00.000Z',
  data: {
    orderId: 'ord-001',
    customerId: 'customer-001',
    currency: 'EUR',
    items: [{ productId: 'sku-001', quantity: 2, unitPriceCents: 1250 }],
    totalCents: 2500,
  },
};

describe('order recovery after a write and before offset acknowledgement', () => {
  let directory: string;
  let database: DatabaseSync;

  function openDatabase() {
    return new DatabaseSync(join(directory, 'orders.sqlite'));
  }

  function processor(topic = 'retail.orders.v1') {
    return new OrderProcessor(new OrderStore(database, topic));
  }

  function storedEvents() {
    return database.prepare('SELECT event_id, payload FROM accepted_order_events').all();
  }

  beforeEach(() => {
    directory = mkdtempSync(join(tmpdir(), 'retail-recovery-'));
    database = openDatabase();
  });

  afterEach(() => {
    database.close();
    rmSync(directory, { recursive: true, force: true });
  });

  it('reopens the database and replays the last unacknowledged event only once', () => {
    expect(processor().process(validOrder).status).toBe('processed');
    database.close();
    database = openDatabase();
    const restarted = processor();
    expect(restarted.process(validOrder).status).toBe('duplicate');
    expect(storedEvents()).toHaveLength(1);
    expect(
      restarted.process({
        ...validOrder,
        eventId: 'evt-002',
        data: { ...validOrder.data, orderId: 'ord-002' },
      }).status,
    ).toBe('processed');
    expect(storedEvents()).toHaveLength(2);
  });

  it('rejects a reused id with changed contents and preserves the original', () => {
    const worker = processor();
    worker.process(validOrder);
    expect(
      worker.process({ ...validOrder, data: { ...validOrder.data, customerId: 'other' } }),
    ).toEqual({ status: 'rejected', reason: 'event_id_payload_conflict: evt-001' });
    expect(JSON.parse(String(storedEvents()[0]?.payload))).toEqual(validOrder);
  });

  it('treats equivalent JSON field orders as the same event', () => {
    const worker = processor();
    worker.process(validOrder);
    expect(worker.process(Object.fromEntries(Object.entries(validOrder).reverse())).status).toBe(
      'duplicate',
    );
  });

  it('allows another delivery to succeed after the storage write fails', () => {
    const worker = processor();
    database.exec(
      "CREATE TRIGGER fail_write BEFORE INSERT ON accepted_order_events BEGIN SELECT RAISE(ABORT, 'injected failure'); END",
    );
    expect(() => worker.process(validOrder)).toThrow('injected failure');
    expect(storedEvents()).toHaveLength(0);
    expect(worker.metrics.processed).toBe(0);
    database.exec('DROP TRIGGER fail_write');
    expect(worker.process(validOrder).status).toBe('processed');
    expect(storedEvents()).toHaveLength(1);
  });

  it('keeps independent topics isolated when they use identical sample ids', () => {
    expect(processor('orders.a').process(validOrder).status).toBe('processed');
    expect(processor('orders.b').process(validOrder).status).toBe('processed');
    expect(storedEvents()).toHaveLength(2);
  });
});
