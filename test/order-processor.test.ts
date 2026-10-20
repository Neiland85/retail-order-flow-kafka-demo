import { describe, expect, it } from 'vitest';
import { OrderProcessor } from '../src/application/order-processor.js';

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

describe('OrderProcessor', () => {
  it('processes a valid order event', () => {
    const processor = new OrderProcessor();

    expect(processor.process(validOrder)).toEqual({
      status: 'processed',
      eventId: 'evt-001',
      orderId: 'ord-001',
    });

    expect(processor.metrics.processed).toBe(1);
  });

  it('rejects an event with an empty items array', () => {
    const processor = new OrderProcessor();
    const invalid = {
      ...validOrder,
      data: { ...validOrder.data, items: [] },
    };

    expect(processor.process(invalid).status).toBe('rejected');
    expect(processor.metrics.rejected).toBe(1);
  });

  it('ignores duplicate event IDs within the same process', () => {
    const processor = new OrderProcessor();

    expect(processor.process(validOrder).status).toBe('processed');
    expect(processor.process(validOrder)).toEqual({
      status: 'duplicate',
      eventId: 'evt-001',
    });

    expect(processor.metrics.processed).toBe(1);
    expect(processor.metrics.duplicates).toBe(1);
  });

  it('rejects malformed input', () => {
    const processor = new OrderProcessor();

    expect(processor.process('{not-json}').status).toBe('rejected');
  });

  it('tracks all received events', () => {
    const processor = new OrderProcessor();
    processor.process(validOrder);
    processor.process(validOrder);
    processor.process(null);

    expect(processor.metrics).toEqual({
      received: 3,
      processed: 1,
      rejected: 1,
      duplicates: 1,
    });
  });
});
