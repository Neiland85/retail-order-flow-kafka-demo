import { describe, expect, it, vi } from 'vitest';
import { OrderProcessor } from '../src/application/order-processor.js';

import {
  EventIdentityConflictError,
  type OrderRepository,
} from '../src/application/order-repository.js';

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

function createProcessor() {
  const save = vi.fn<OrderRepository['save']>().mockResolvedValue('processed');

  const processor = new OrderProcessor({ save });

  return { processor, save };
}

describe('OrderProcessor', () => {
  it('processes a valid order event', async () => {
    const { processor, save } = createProcessor();

    expect(await processor.process(validOrder)).toEqual({
      status: 'processed',
      eventId: 'evt-001',
      orderId: 'ord-001',
    });

    expect(save).toHaveBeenCalledWith(validOrder);
    expect(processor.metrics.processed).toBe(1);
  });

  it('rejects an event with an empty items array', async () => {
    const { processor, save } = createProcessor();

    const invalid = {
      ...validOrder,
      data: { ...validOrder.data, items: [] },
    };

    expect((await processor.process(invalid)).status).toBe('rejected');
    expect(processor.metrics.rejected).toBe(1);
    expect(save).not.toHaveBeenCalled();
  });

  it('handles duplicate events reported by the repository', async () => {
    const { processor, save } = createProcessor();

    save.mockResolvedValueOnce('processed').mockResolvedValueOnce('duplicate');

    expect((await processor.process(validOrder)).status).toBe('processed');

    expect(await processor.process(validOrder)).toEqual({
      status: 'duplicate',
      eventId: 'evt-001',
    });

    expect(processor.metrics.processed).toBe(1);
    expect(processor.metrics.duplicates).toBe(1);
  });

  it('rejects malformed input without accessing storage', async () => {
    const { processor, save } = createProcessor();

    expect((await processor.process('{not-json}')).status).toBe('rejected');
    expect(save).not.toHaveBeenCalled();
  });

  it('tracks all received events', async () => {
    const { processor, save } = createProcessor();

    save.mockResolvedValueOnce('processed').mockResolvedValueOnce('duplicate');

    await processor.process(validOrder);
    await processor.process(validOrder);
    await processor.process(null);

    expect(processor.metrics).toEqual({
      received: 3,
      processed: 1,
      rejected: 1,
      duplicates: 1,
      failed: 0,
    });
  });

  it('propagates storage errors and allows a subsequent retry', async () => {
    const { processor, save } = createProcessor();

    save.mockRejectedValueOnce(new Error('database unavailable'));

    await expect(processor.process(validOrder)).rejects.toThrow('database unavailable');

    expect(processor.metrics.failed).toBe(1);
    expect(processor.metrics.processed).toBe(0);

    expect((await processor.process(validOrder)).status).toBe('processed');

    expect(processor.metrics.processed).toBe(1);
  });

  it('propagates event identity conflicts', async () => {
    const { processor, save } = createProcessor();

    save.mockRejectedValueOnce(new EventIdentityConflictError(validOrder.eventId));

    await expect(processor.process(validOrder)).rejects.toBeInstanceOf(EventIdentityConflictError);

    expect(processor.metrics.failed).toBe(1);
    expect(processor.metrics.duplicates).toBe(0);
    expect(processor.metrics.processed).toBe(0);
  });
});
