import { describe, expect, it, vi } from 'vitest';
import type { Consumer, EachMessagePayload } from 'kafkajs';

import { OrderProcessor } from '../src/application/order-processor.js';
import {
  EventIdentityConflictError,
  type OrderRepository,
} from '../src/application/order-repository.js';
import { createOrderMessageHandler } from '../src/infrastructure/kafka-order-handler.js';

const event = {
  eventId: 'evt-handler-001',
  eventType: 'OrderCreated',
  occurredAt: '2026-12-08T12:00:00.000Z',
  data: {
    orderId: 'ord-handler-001',
    customerId: 'synthetic',
    currency: 'EUR',
    items: [
      {
        productId: 'sku-001',
        quantity: 1,
        unitPriceCents: 500,
      },
    ],
    totalCents: 500,
  },
};

function payload(offset = '0', value = JSON.stringify(event)): EachMessagePayload {
  return {
    topic: 'retail.orders.test',
    partition: 0,
    message: {
      key: Buffer.from(event.eventId),
      value: Buffer.from(value),
      offset,
      timestamp: '0',
      attributes: 0,
      headers: {},
    },
    heartbeat: () => Promise.resolve(),
    pause: () => () => undefined,
  };
}

function harness() {
  const save = vi.fn<OrderRepository['save']>().mockResolvedValue('processed');

  const commitOffsets = vi.fn<Consumer['commitOffsets']>().mockResolvedValue(undefined);

  const processor = new OrderProcessor({ save });

  const handler = createOrderMessageHandler(processor, { commitOffsets });

  return { save, commitOffsets, handler, processor };
}

describe('Kafka acknowledgement safety', () => {
  it('ACK-001: persists before committing the offset', async () => {
    const { save, commitOffsets, handler } = harness();

    save.mockImplementation(async () => {
      expect(commitOffsets).not.toHaveBeenCalled();
      return 'processed';
    });

    await handler(payload());

    expect(commitOffsets).toHaveBeenCalledTimes(1);
    expect(commitOffsets).toHaveBeenCalledWith([
      {
        topic: 'retail.orders.test',
        partition: 0,
        offset: '1',
      },
    ]);
  });

  it('ACK-002: acknowledges a persistent duplicate', async () => {
    const { save, commitOffsets, handler } = harness();

    save.mockResolvedValueOnce('duplicate');

    await handler(payload());

    expect(commitOffsets).toHaveBeenCalledTimes(1);
  });

  it('ACK-003: never acknowledges a storage failure', async () => {
    const { save, commitOffsets, handler } = harness();

    save.mockRejectedValueOnce(new Error('database unavailable'));

    await expect(handler(payload())).rejects.toThrow('database unavailable');

    expect(commitOffsets).not.toHaveBeenCalled();
  });

  it('ACK-004: never acknowledges an identity conflict', async () => {
    const { save, commitOffsets, handler } = harness();

    save.mockRejectedValueOnce(new EventIdentityConflictError(event.eventId));

    await expect(handler(payload())).rejects.toBeInstanceOf(EventIdentityConflictError);

    expect(commitOffsets).not.toHaveBeenCalled();
  });

  it('ACK-005: preserves large Kafka offsets exactly', async () => {
    const { commitOffsets, handler } = harness();

    await handler(payload('9007199254740993'));

    expect(commitOffsets).toHaveBeenCalledWith([
      {
        topic: 'retail.orders.test',
        partition: 0,
        offset: '9007199254740994',
      },
    ]);
  });

  it('ACK-006: propagates Kafka commit failures', async () => {
    const { commitOffsets, handler } = harness();

    commitOffsets.mockRejectedValueOnce(new Error('offset commit failed'));

    await expect(handler(payload())).rejects.toThrow('offset commit failed');

    expect(commitOffsets).toHaveBeenCalledTimes(1);
  });
});

describe('Kafka automatic storage recovery', () => {
  function transientError() {
    return Object.assign(new Error('Connection reset'), { code: 'ECONNRESET' });
  }

  function retryHarness(maxAttempts = 3) {
    const { save, commitOffsets, processor } = harness();

    const heartbeat = vi.fn<() => Promise<void>>().mockResolvedValue(undefined);

    const sleep = vi.fn<(ms: number) => Promise<void>>().mockResolvedValue(undefined);

    const onRetry = vi.fn();

    const handler = createOrderMessageHandler(processor, { commitOffsets }, undefined, {
      maxAttempts,
      random: () => 0.5,
      sleep,
      onRetry,
    });

    const message = {
      ...payload(),
      heartbeat,
    };

    return {
      save,
      commitOffsets,
      processor,
      heartbeat,
      sleep,
      onRetry,
      handler,
      message,
    };
  }

  it('REC-001: recovers from transient storage failures', async () => {
    const { save, commitOffsets, handler, message, processor, sleep } = retryHarness();

    save
      .mockRejectedValueOnce(transientError())
      .mockRejectedValueOnce(transientError())
      .mockResolvedValueOnce('processed');

    await handler(message);

    expect(save).toHaveBeenCalledTimes(3);
    expect(commitOffsets).toHaveBeenCalledTimes(1);

    expect(sleep.mock.calls).toEqual([[50], [100]]);

    expect(processor.metrics).toEqual({
      received: 1,
      processed: 1,
      rejected: 0,
      duplicates: 0,
      failed: 0,
    });
  });

  it('REC-002: preserves heartbeat checkpoints between attempts', async () => {
    const { save, heartbeat, handler, message, onRetry, commitOffsets } = retryHarness();

    save.mockRejectedValueOnce(transientError()).mockImplementationOnce(async () => {
      expect(heartbeat).toHaveBeenCalledTimes(2);
      expect(commitOffsets).not.toHaveBeenCalled();

      return 'processed';
    });

    await handler(message);

    expect(onRetry).toHaveBeenCalledTimes(1);
    expect(heartbeat).toHaveBeenCalledTimes(2);
    expect(commitOffsets).toHaveBeenCalledTimes(1);
  });

  it('REC-003: leaves the offset uncommitted after retry exhaustion', async () => {
    const { save, commitOffsets, handler, message, processor, onRetry } = retryHarness();

    const error = transientError();

    save.mockRejectedValue(error);

    await expect(handler(message)).rejects.toBe(error);

    expect(save).toHaveBeenCalledTimes(3);
    expect(onRetry).toHaveBeenCalledTimes(2);
    expect(commitOffsets).not.toHaveBeenCalled();

    expect(processor.metrics.received).toBe(1);
    expect(processor.metrics.failed).toBe(1);
    expect(processor.metrics.processed).toBe(0);
  });

  it('REC-004: never retries permanent identity conflicts', async () => {
    const { save, commitOffsets, handler, message, sleep, onRetry } = retryHarness();

    const error = new EventIdentityConflictError(event.eventId);

    save.mockRejectedValue(error);

    await expect(handler(message)).rejects.toBe(error);

    expect(save).toHaveBeenCalledTimes(1);
    expect(sleep).not.toHaveBeenCalled();
    expect(onRetry).not.toHaveBeenCalled();
    expect(commitOffsets).not.toHaveBeenCalled();
  });

  it('REC-005: aborts storage retries if the heartbeat fails', async () => {
    const { save, heartbeat, handler, message, commitOffsets, processor } = retryHarness();

    save.mockRejectedValueOnce(transientError());

    heartbeat.mockRejectedValueOnce(new Error('Consumer group membership lost'));

    await expect(handler(message)).rejects.toThrow('Consumer group membership lost');

    expect(save).toHaveBeenCalledTimes(1);
    expect(commitOffsets).not.toHaveBeenCalled();
    expect(processor.metrics.failed).toBe(1);
  });

  it('REC-006: never retries SQL because a Kafka commit failed', async () => {
    const { save, commitOffsets, handler, message, onRetry } = retryHarness();

    const error = transientError();

    commitOffsets.mockRejectedValueOnce(error);

    await expect(handler(message)).rejects.toBe(error);

    expect(save).toHaveBeenCalledTimes(1);
    expect(commitOffsets).toHaveBeenCalledTimes(1);
    expect(onRetry).not.toHaveBeenCalled();
  });
});
